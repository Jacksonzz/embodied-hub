#!/usr/bin/env python3
"""Embodied Hub 开源具身智能远程指挥舱 HTTP 服务（纯 Python 标准库，兼容 Python 3.10 ~ 3.14）。

提供：
- 实时推流与状态 REST API（/api/live/*）
- 多路并发 MJPEG 实时视频流（/api/live/stream.mjpg）与单帧回退（/api/live/frame.jpg）
- SSE 实时状态与告警事件流（/api/live/events，带 15s 心跳）
- 黑匣子历史复盘（/api/blackbox/*）
- 声明式技能注册中心与 4 把安全锁受控调度（/api/skills, /api/control/*）
- 多模态视觉语音监督大脑桥接（OpenAI / Gemini Live / 本地 vLLM & Ollama，/api/brain/*）
- 离线评测回放与通用日志体检（/api/legacy/*）
- 安全静态前端托管（/ -> embodied_hub/static/）
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import queue
import socket
import sys
import time
from typing import Any, Callable
from urllib.parse import parse_qs, unquote, urlsplit

# 兼容从仓库根目录或 embodied_hub 目录直接运行
HERE = Path(__file__).resolve().parent
REPO_ROOT = HERE.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from embodied_hub import protocol as proto
from embodied_hub.live_bridge import LiveBrainBridge, MAX_AUDIO_CHUNK_BYTES
from embodied_hub.scheduler import TaskScheduler
from embodied_hub.skills import SkillRegistry
from embodied_hub.state import (
    HubState,
    MAX_FRAME_BYTES,
    MAX_LOG_BYTES,
    MAX_SNAPSHOT_BYTES,
    Problem,
    decode_overlay_header,
    is_path_within,
    make_placeholder_jpeg,
    safe_read_file,
    validate_safe_id,
)


STATIC_DIR = HERE / "static"
MAX_JSON_BODY = max(MAX_SNAPSHOT_BYTES * 2, MAX_LOG_BYTES * 3) + 4096
API_BRAIN_AUDIO = getattr(proto, "API_BRAIN_AUDIO", "/api/brain/audio")
API_BRAIN_PROVIDER = getattr(proto, "API_BRAIN_PROVIDER", "/api/brain/provider")
API_BRAIN_CHANNEL = getattr(proto, "API_BRAIN_CHANNEL", "/api/brain/channel")
API_LIVE_CHANNEL_CLOSE = getattr(proto, "API_LIVE_CHANNEL_CLOSE", "/api/live/channel/close")
API_LIVE_CONTROL_DELTA = getattr(proto, "API_LIVE_CONTROL_DELTA", "/api/live/control_delta")
PC_WEBCAM_CHANNEL = "pc_webcam"

STATIC_MIMES: dict[str, str] = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".mjs": "application/javascript; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".ico": "image/x-icon",
    ".woff2": "font/woff2",
}

_FALLBACK_INDEX_HTML = (
    "<!doctype html><html lang='zh-CN'><head><meta charset='utf-8'>"
    "<title>Embodied Hub · 具身智能远程指挥舱</title></head>"
    "<body style='background:#0b1120;color:#e2e8f0;font-family:sans-serif;padding:32px'>"
    "<h2>Embodied Hub 具身智能远程指挥舱后端已就绪</h2>"
    "<p>前端静态页面 <code>embodied_hub/static/index.html</code> 尚未部署，API 已全部可用：<a style='color:#38bdf8' href='/api/health'>/api/health</a></p>"
    "</body></html>"
).encode("utf-8")


class HubApplication:
    """中控台后端依赖聚合容器（可被 server 或单元测试直接组装）。"""

    def __init__(
        self,
        *,
        repo_root: Path | str = REPO_ROOT,
        static_dir: Path | str = STATIC_DIR,
        skills_file: Path | str | None = None,
        blackbox_dir: Path | str | None = None,
        bind: str = "127.0.0.1",
        port: int = proto.DEFAULT_HUB_PORT,
        operator_token: str | None = None,
        ingest_token: str | None = None,
        allow_real_hardware: bool = False,
        sse_heartbeat_s: float = proto.DEFAULT_SSE_HEARTBEAT_SECONDS,
        brain_session_factory: Callable[[dict[str, Any]], Any] | None = None,
        brain_provider: str | None = None,
        openai_base_url: str | None = None,
        local_brain_url: str | None = None,
        local_streaming_url: str | None = None,
        local_asr_url: str | None = None,
        brain_fallback_to_gemini: bool | None = None,
    ) -> None:
        self.repo_root = Path(repo_root).resolve()
        self.static_dir = Path(static_dir).resolve()
        self.bind = bind
        self.port = int(port)
        self.sse_heartbeat_s = max(0.2, float(sse_heartbeat_s))

        skills_path = Path(skills_file).resolve() if skills_file else (HERE / "skills.json").resolve()
        self.state = HubState(repo_root=self.repo_root, blackbox_dir=blackbox_dir)
        self.registry = SkillRegistry(config_path=skills_path, repo_root=self.repo_root)

        self.brain = LiveBrainBridge(
            state=self.state,
            repo_root=self.repo_root,
            session_factory=brain_session_factory,
            default_provider=brain_provider,
            openai_base_url=openai_base_url,
            local_base_url=local_brain_url,
            local_streaming_url=local_streaming_url,
            local_asr_url=local_asr_url,
            fallback_to_gemini=brain_fallback_to_gemini,
        )
        self.scheduler = TaskScheduler(
            registry=self.registry,
            state=self.state,
            operator_token=operator_token,
            ingest_token=ingest_token,
            monitor_url=f"http://127.0.0.1:{self.port}",
            allow_real_hardware=allow_real_hardware,
            on_estop=lambda reason: self.brain.stop(reason=f"联动急停: {reason}", wait_timeout=0.0),
        )
        self.brain.set_on_estop_tool(lambda reason: self.scheduler.trigger_estop(reason=f"Live 大脑急停: {reason}"))
        self.brain.set_skill_callbacks(
            on_list_skills=self.scheduler.list_skills_payload,
            on_run_skill=lambda skill_id, params, confirm_hw: self.scheduler.run_skill(
                skill_id,
                params,
                preflight_confirmed=bool(confirm_hw),
            ),
            on_stop_skill=lambda reason: self.scheduler.stop_running_job(reason=f"Live 大脑停止: {reason}"),
            on_scheduler_status=self.scheduler.get_status,
        )
        self.state.set_status_providers(
            scheduler_provider=self.scheduler.get_status,
            brain_provider=self.brain.get_status,
        )

    def bind_actual_port(self, actual_port: int) -> None:
        self.port = int(actual_port)
        self.scheduler.set_monitor_url(f"http://127.0.0.1:{self.port}")

    def health_payload(self) -> dict[str, Any]:
        return {
            "status": "ok",
            "version": proto.HUB_VERSION,
            "mode": "hub",
            "bind": self.bind,
            "port": self.port,
            "operator_auth_enabled": True,
            "operator_auth_mode": self.scheduler.operator_auth_mode,
            "ingest_auth_enabled": bool(self.scheduler.ingest_token),
            "active_session_id": self.state.get_active_session_id(),
            "channels": self.state.get_active_channel_names(),
            "brain_status": self.brain.get_status(),
            "time": dt.datetime.now().isoformat(timespec="seconds"),
        }

    def read_static_asset(self, rel_path: str) -> tuple[bytes, str]:
        """白名单安全读取静态前端资源，彻底杜绝目录穿越与符号链接外链。"""
        data, mime, _ = self.read_static_asset_with_meta(rel_path)
        return data, mime

    def read_static_asset_with_meta(self, rel_path: str) -> tuple[bytes, str, str]:
        """白名单安全读取静态前端资源并生成内容指纹 ETag，避免浏览器强缓存旧前端。"""
        clean = unquote(rel_path).lstrip("/")
        if not clean:
            clean = "index.html"
        parts = [p for p in clean.split("/") if p]
        if not parts or any(p in (".", "..") or "\\" in p or ":" in p or "\x00" in p for p in parts):
            raise Problem(403, "非法静态资源路径")
        target = self.static_dir.joinpath(*parts)
        ext = target.suffix.lower()
        mime = STATIC_MIMES.get(ext)
        if mime is None:
            raise Problem(403, "不支持的静态文件类型")
        if not is_path_within(self.static_dir, target, directory=False):
            if clean == "index.html":
                etag = f'"{hashlib.sha256(_FALLBACK_INDEX_HTML).hexdigest()[:16]}"'
                return _FALLBACK_INDEX_HTML, "text/html; charset=utf-8", etag
            raise Problem(404, "静态资源不存在")
        data = safe_read_file(self.static_dir, target, 8 * 1024 * 1024)
        etag = f'"{hashlib.sha256(data).hexdigest()[:16]}"'
        return data, mime, etag

    def close_channel(self, channel: str) -> dict[str, Any]:
        """关闭指定视频通道并从活跃视频墙及叠加层中即时移除，唤醒旧 MJPEG 连接干净退出。"""
        ch_name = validate_safe_id(channel, "channel", is_channel=True)
        with self.state._lock:
            buf = self.state._channels.pop(ch_name, None)
            self.state._overlays.pop(ch_name, None)
            if buf is not None:
                self.state._persist_session_json_unlocked()
        if buf is not None:
            buf.notify_shutdown()
            self.state.publish("state_patch", self.state.get_full_state())
        return {
            "ok": True,
            "channel": ch_name,
            "closed": buf is not None,
            "channels": self.state.get_active_channel_names(),
        }

    def shutdown(self) -> None:
        self.state.close()
        self.brain.shutdown()
        self.scheduler.shutdown()


class HubHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, server_address: tuple[str, int], handler_cls: type[BaseHTTPRequestHandler], app: HubApplication):
        self.app = app
        super().__init__(server_address, handler_cls)
        app.bind_actual_port(self.server_port)

    def handle_error(self, request: Any, client_address: Any) -> None:
        exc = sys.exc_info()[1]
        if isinstance(exc, (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, TimeoutError)):
            return
        super().handle_error(request, client_address)

    def server_close(self) -> None:
        try:
            self.app.shutdown()
        finally:
            super().server_close()


class HubRequestHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = f"EmbodiedHub/{proto.HUB_VERSION}"
    sys_version = ""

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        # 避免泄露敏感路径与口令，保持服务日志清爽
        pass

    @property
    def app(self) -> HubApplication:
        return self.server.app  # type: ignore[attr-defined]

    def _send_security_headers(
        self,
        *,
        is_stream: bool = False,
        cache_control: str | None = None,
    ) -> None:
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("X-Frame-Options", "DENY")
        if is_stream:
            self.send_header("Cache-Control", cache_control or "no-store, no-cache, must-revalidate")
            self.send_header("Pragma", "no-cache")
            self.send_header("X-Accel-Buffering", "no")
        else:
            self.send_header("Cache-Control", cache_control or "no-store")
            self.send_header(
                "Content-Security-Policy",
                "default-src 'self'; img-src 'self' data: blob:; media-src 'self' data: blob:; "
                "worker-src 'self' blob:; connect-src 'self' blob:; "
                "style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline' blob:; "
                "frame-ancestors 'none'; base-uri 'self'; form-action 'self'",
            )

    def _graceful_close_unread_body(self) -> None:
        """RFC 7230 §6.6：存在未消费请求体时先半关闭写端再有界排空接收缓冲，防 Windows TCP RST 冲掉 413/403 响应。"""
        self.close_connection = True
        try:
            self.wfile.flush()
        except OSError:
            pass
        try:
            self.connection.shutdown(socket.SHUT_WR)
        except OSError:
            pass
        # 短超时 + 有界字节数排空（最多 8 MiB / 最长 0.6s），防大包 DoS 并确保对端完整读到错误响应
        deadline = time.monotonic() + 0.6
        drained = 0
        max_drain = 8 * 1024 * 1024
        try:
            self.connection.settimeout(0.15)
            while drained < max_drain and time.monotonic() < deadline:
                chunk = self.connection.recv(65536)
                if not chunk:
                    break
                drained += len(chunk)
        except OSError:
            pass

    def _send_bytes(
        self,
        status: int,
        mime: str,
        data: bytes,
        extra_headers: dict[str, str] | None = None,
        *,
        cache_control: str | None = None,
    ) -> None:
        unread = bool(getattr(self, "_has_unread_body", False))
        if unread:
            self.close_connection = True
        custom_cc = cache_control
        filtered_extra: list[tuple[str, str]] = []
        has_conn_hdr = False
        if extra_headers:
            for k, v in extra_headers.items():
                lk = k.lower()
                if lk == "cache-control":
                    custom_cc = v
                    continue
                if lk == "connection":
                    has_conn_hdr = True
                filtered_extra.append((k, v))
        try:
            self.send_response(status)
            self.send_header("Content-Type", mime)
            self.send_header("Content-Length", str(len(data)))
            self._send_security_headers(is_stream=False, cache_control=custom_cc)
            for k, v in filtered_extra:
                self.send_header(k, v)
            if self.close_connection and not has_conn_hdr:
                self.send_header("Connection", "close")
            self.end_headers()
            if self.command != "HEAD" and data:
                self.wfile.write(data)
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, TimeoutError, OSError):
            self.close_connection = True
            return
        if unread:
            self._graceful_close_unread_body()

    @staticmethod
    def _etag_matches(if_none_match: str | None, etag: str) -> bool:
        if not if_none_match:
            return False
        norm_target = etag.strip()
        if norm_target.startswith("W/"):
            norm_target = norm_target[2:].strip()
        for part in if_none_match.split(","):
            cand = part.strip()
            if cand == "*":
                return True
            if cand.startswith("W/"):
                cand = cand[2:].strip()
            if cand == norm_target:
                return True
        return False

    def _serve_static(self, rel_path: str) -> None:
        data, mime, etag = self.app.read_static_asset_with_meta(rel_path)
        if self._etag_matches(self.headers.get("If-None-Match"), etag):
            try:
                self.send_response(304)
                self.send_header("ETag", etag)
                self._send_security_headers(is_stream=False, cache_control="no-cache")
                self.end_headers()
                self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, TimeoutError, OSError):
                self.close_connection = True
            return
        self._send_bytes(
            200,
            mime,
            data,
            extra_headers={"ETag": etag},
            cache_control="no-cache",
        )

    def _reply_json(self, data: Any, status: int = 200) -> None:
        raw = proto.json_dumps_bytes(data)
        self._send_bytes(status, "application/json; charset=utf-8", raw)

    def _read_body_bytes(self, max_bytes: int) -> bytes:
        if self.headers.get("Transfer-Encoding"):
            raise Problem(400, "暂不支持 chunked 传输编码，请传入 Content-Length")
        lengths = self.headers.get_all("Content-Length") or []
        if len(lengths) == 0:
            self._has_unread_body = False
            return b""
        if len(lengths) != 1 or not lengths[0].strip().isdigit():
            raise Problem(411, "无效或缺失 Content-Length")
        size = int(lengths[0].strip())
        if size > max_bytes:
            raise Problem(413, f"请求体大小 ({size} B) 超过上限 ({max_bytes} B)")
        if size == 0:
            self._has_unread_body = False
            return b""
        data = self.rfile.read(size)
        if len(data) < size:
            raise Problem(400, "请求体接收不完整")
        self._has_unread_body = False
        return data

    def _read_json_body(self, *, allow_empty: bool = False, max_bytes: int = MAX_JSON_BODY) -> dict[str, Any]:
        raw = self._read_body_bytes(max_bytes)
        if not raw:
            if allow_empty:
                return {}
            raise Problem(400, "请求体不能为空")
        try:
            obj = json.loads(raw.decode("utf-8-sig"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise Problem(400, f"JSON 解析失败: {exc}") from None
        if not isinstance(obj, dict):
            raise Problem(400, "请求体顶层必须为 JSON 对象")
        return obj

    def _operator_token_header(self) -> str | None:
        return self.headers.get(proto.HEADER_OPERATOR_TOKEN)

    def _ingest_token(self, params: dict[str, list[str]]) -> str | None:
        tok = self.headers.get(proto.HEADER_INGEST_TOKEN)
        if tok:
            return tok
        vals = params.get("ingest_token")
        return vals[0] if vals else None

    def _single_param(self, params: dict[str, list[str]], key: str, default: str | None = None) -> str | None:
        vals = params.get(key)
        if not vals:
            return default
        return vals[0]

    # ---- 流式长连接处理：MJPEG 与 SSE ----

    def _serve_mjpeg(self, params: dict[str, list[str]]) -> None:
        channel = self._single_param(params, "channel", "head") or "head"
        buf = self.app.state.get_channel(channel, create=True)
        assert buf is not None

        max_frames_str = self._single_param(params, "max_frames")
        max_frames: int | None = None
        if max_frames_str is not None:
            if not max_frames_str.isdigit() or int(max_frames_str) <= 0:
                raise Problem(400, "max_frames 必须为正整数")
            max_frames = int(max_frames_str)

        try:
            self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        self.connection.settimeout(12.0)
        self.close_connection = True

        boundary = proto.DEFAULT_MJPEG_BOUNDARY
        self.send_response(200)
        self.send_header("Content-Type", f"multipart/x-mixed-replace; boundary={boundary}")
        self.send_header("Connection", "close")
        self._send_security_headers(is_stream=True)
        self.end_headers()
        if self.command == "HEAD":
            return

        sent_count = 0
        last_seq = 0
        jpeg, seq, _ = buf.latest()
        if jpeg is None:
            # 短等首帧到达，避免刚开流就闪占位图
            jpeg, seq = buf.wait_next(0, timeout=0.15, shutdown_event=self.app.state.shutdown_event)

        if jpeg is None:
            first_bytes = make_placeholder_jpeg(buf.name)
        else:
            first_bytes = jpeg
            last_seq = seq

        try:
            self.wfile.write(proto.format_mjpeg_part(first_bytes, boundary=boundary))
            self.wfile.flush()
            sent_count += 1
            last_send_mono = time.monotonic()

            while not self.app.state.shutdown_event.is_set():
                if self.app.state.get_channel(buf.name) is not buf:
                    break
                if max_frames is not None and sent_count >= max_frames:
                    break
                next_jpeg, next_seq = buf.wait_next(last_seq, timeout=1.5, shutdown_event=self.app.state.shutdown_event)
                if self.app.state.shutdown_event.is_set() or self.app.state.get_channel(buf.name) is not buf:
                    break
                if next_jpeg is not None and next_seq != last_seq:
                    self.wfile.write(proto.format_mjpeg_part(next_jpeg, boundary=boundary))
                    self.wfile.flush()
                    last_seq = next_seq
                    sent_count += 1
                    last_send_mono = time.monotonic()
                elif time.monotonic() - last_send_mono >= 2.5:
                    # 无新帧时低频保活，及时探测对端死连接并释放 TCP 槽位
                    keep_bytes = next_jpeg if next_jpeg is not None else make_placeholder_jpeg(buf.name)
                    self.wfile.write(proto.format_mjpeg_part(keep_bytes, boundary=boundary))
                    self.wfile.flush()
                    sent_count += 1
                    last_send_mono = time.monotonic()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, TimeoutError, OSError):
            pass

    def _serve_sse(self, params: dict[str, list[str]]) -> None:
        max_events_str = self._single_param(params, "max_events")
        max_events: int | None = None
        if max_events_str is not None:
            if not max_events_str.isdigit() or int(max_events_str) <= 0:
                raise Problem(400, "max_events 必须为正整数")
            max_events = int(max_events_str)

        try:
            self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        # 写入超时保护：防半开死连接长期挂起线程与订阅队列（队列等待本身不依赖 socket 超时）
        self.connection.settimeout(15.0)
        self.close_connection = True

        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Connection", "close")
        self._send_security_headers(is_stream=True)
        self.end_headers()
        if self.command == "HEAD":
            return

        sub_q = self.app.state.subscribe()
        sent_count = 0
        try:
            # 建连后立即推送一次当前快照，确保前端秒级同步
            init_chunk = proto.format_sse_event("state_patch", self.app.state.get_full_state(), retry_ms=3000)
            self.wfile.write(init_chunk)
            self.wfile.flush()
            sent_count += 1

            while not self.app.state.shutdown_event.is_set():
                if max_events is not None and sent_count >= max_events:
                    break
                try:
                    item = sub_q.get(timeout=self.app.sse_heartbeat_s)
                except queue.Empty:
                    if self.app.state.shutdown_event.is_set():
                        break
                    self.wfile.write(proto.format_sse_comment("ping"))
                    self.wfile.flush()
                    continue
                if item is None:
                    break
                event_name, payload = item
                self.wfile.write(proto.format_sse_event(event_name, payload))
                self.wfile.flush()
                sent_count += 1
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, TimeoutError, OSError):
            pass
        finally:
            self.app.state.unsubscribe(sub_q)

    # ---- 请求分发 ----

    def _dispatch_get(self, path: str, params: dict[str, list[str]]) -> None:
        if path == proto.API_HEALTH:
            return self._reply_json(self.app.health_payload())

        if path == proto.API_LIVE_STATE:
            return self._reply_json(self.app.state.get_full_state())

        if path == API_LIVE_CONTROL_DELTA:
            return self._reply_json(self.app.state.get_control_delta())

        if path == proto.API_LIVE_STREAM_MJPG:
            return self._serve_mjpeg(params)

        if path == proto.API_LIVE_FRAME_JPG:
            channel = self._single_param(params, "channel", "head") or "head"
            jpeg, seq, _ = self.app.state.get_latest_frame(channel)
            if jpeg is None:
                if self._single_param(params, "strict") == "1":
                    raise Problem(404, f"通道 {channel} 尚无实时视频帧")
                return self._send_bytes(
                    200,
                    "image/jpeg",
                    make_placeholder_jpeg(channel),
                    extra_headers={"X-Hub-Placeholder": "1"},
                )
            return self._send_bytes(200, "image/jpeg", jpeg, extra_headers={"X-Frame-Seq": str(seq)})

        if path == proto.API_LIVE_SNAPSHOT:
            sid = self._single_param(params, "session_id")
            snap_id = self._single_param(params, "id")
            if not sid or not snap_id:
                raise Problem(400, "需要同时提供 session_id 与 id 参数")
            data, mime = self.app.state.read_snapshot(sid, snap_id)
            return self._send_bytes(200, mime, data)

        if path == proto.API_LIVE_EVENTS_SSE:
            return self._serve_sse(params)

        if path == proto.API_BLACKBOX_SESSIONS:
            return self._reply_json({"sessions": self.app.state.list_blackbox_sessions()})

        if path == proto.API_BLACKBOX_SESSION:
            sid = self._single_param(params, "id")
            if not sid:
                raise Problem(400, "缺少查询参数 id")
            return self._reply_json(self.app.state.get_blackbox_session(sid))

        if path == proto.API_SKILLS:
            return self._reply_json(self.app.scheduler.list_skills_payload())

        if path == proto.API_BRAIN_STATUS:
            return self._reply_json(self.app.brain.get_status())

        if path == proto.API_LEGACY_ARENA_RUNS:
            return self._reply_json(self.app.state.legacy.scan_arena_runs())

        if path == proto.API_LEGACY_ARENA_FRAME:
            rel_path = self._single_param(params, "path")
            if not rel_path:
                raise Problem(400, "缺少查询参数 path")
            data = self.app.state.legacy.read_arena_frame(rel_path)
            return self._send_bytes(200, "image/png", data)

        if path == proto.API_LEGACY_LOG_FILES:
            return self._reply_json({"files": sorted(self.app.state.legacy.list_log_files().keys())})

        # 静态前端托管（Cache-Control: no-cache + ETag，避免更新前端后被浏览器强缓存卡住旧界面）
        if path in ("/", "/index.html"):
            return self._serve_static("index.html")
        if path.startswith("/static/"):
            rel = path[len("/static/"):]
            return self._serve_static(rel)

        raise Problem(404, f"未提供接口或资源: {path}")

    def _dispatch_post(self, path: str, params: dict[str, list[str]]) -> None:
        # 1. 推流接口（可选推流令牌）
        if path == proto.API_LIVE_SESSION:
            self.app.scheduler.require_ingest(self._ingest_token(params))
            body = self._read_json_body()
            return self._reply_json(self.app.state.start_or_update_session(body))

        if path == proto.API_LIVE_FRAME:
            channel = self._single_param(params, "channel", "head") or "head"
            ingest_tok = self._ingest_token(params)
            op_tok = self._operator_token_header()
            # 本机浏览器摄像头通道 pc_webcam 在已解锁操控口令（X-Hub-Operator-Token）时也可直接放行推帧
            if not self.app.scheduler.verify_ingest_token(ingest_tok):
                if not (channel == PC_WEBCAM_CHANNEL and self.app.scheduler.verify_operator_token(op_tok)):
                    self.app.scheduler.require_ingest(ingest_tok)
            session_id = self._single_param(params, "session_id")
            fps_str = self._single_param(params, "fps")
            reported_fps: float | None = None
            if fps_str:
                try:
                    reported_fps = float(fps_str)
                except ValueError:
                    raise Problem(400, f"无效 fps 参数: {fps_str!r}") from None
            jpeg_bytes = self._read_body_bytes(MAX_FRAME_BYTES)
            overlay_hdr = self.headers.get(proto.HEADER_OVERLAY_JSON)
            overlay_obj = decode_overlay_header(overlay_hdr) if overlay_hdr else None
            res = self.app.state.push_frame(
                channel,
                jpeg_bytes,
                session_id=session_id,
                reported_fps=reported_fps,
                overlay=overlay_obj,
            )
            return self._reply_json(res)

        if path == API_LIVE_CHANNEL_CLOSE:
            self.app.scheduler.require_operator(self._operator_token_header())
            channel = self._single_param(params, "channel")
            if not channel:
                body = self._read_json_body(allow_empty=True)
                raw_ch = body.get("channel")
                channel = raw_ch.strip() if isinstance(raw_ch, str) else ""
            else:
                # 若客户端顺带发送了空 JSON 体（如 {}），安全消费避免残留
                self._read_body_bytes(4096)
            if not channel:
                raise Problem(400, "缺少 channel 参数")
            return self._reply_json(self.app.close_channel(channel))

        if path == proto.API_LIVE_EVENT:
            self.app.scheduler.require_ingest(self._ingest_token(params))
            body = self._read_json_body()
            return self._reply_json(self.app.state.ingest_event(body))

        # 2. 观摩 / 操控解锁与 4 把安全锁调度接口
        if path == proto.API_CONTROL_UNLOCK:
            body = self._read_json_body(allow_empty=True)
            token = body.get("token") if isinstance(body.get("token"), str) else self._operator_token_header()
            if not self.app.scheduler.verify_operator_token(token):
                raise Problem(403, "操控口令不正确，仍保持只读观摩模式", extra={"unlocked": False})
            return self._reply_json({"ok": True, "unlocked": True, "mode": "operator"})

        if path == proto.API_CONTROL_RUN:
            self.app.scheduler.require_operator(self._operator_token_header())
            body = self._read_json_body()
            skill_id = body.get("skill_id")
            if not isinstance(skill_id, str) or not skill_id.strip():
                raise Problem(400, "缺少 skill_id")
            raw_params = body.get("params")
            preflight_confirmed = bool(body.get("preflight_confirmed", False))
            res = self.app.scheduler.run_skill(
                skill_id,
                raw_params,
                preflight_confirmed=preflight_confirmed,
            )
            return self._reply_json(res)

        if path == proto.API_CONTROL_STOP:
            self.app.scheduler.require_operator(self._operator_token_header())
            body = self._read_json_body(allow_empty=True)
            reason = str(body.get("reason") or "操作员请求停止")[:200]
            return self._reply_json(self.app.scheduler.stop_running_job(reason=reason))

        if path == API_LIVE_CONTROL_DELTA:
            self.app.scheduler.require_operator(self._operator_token_header())
            body = self._read_json_body()
            allowed_keys = {
                "dx_mm",
                "dy_mm",
                "dz_mm",
                "delta_deg",
                "phase_override",
                "estop",
                "reset",
                "reason",
            }
            unknown = [k for k in body if k not in allowed_keys]
            if unknown:
                raise Problem(400, f"拒绝未知 control_delta 字段: {', '.join(sorted(unknown))}")
            reset_raw = body.get("reset", False)
            if not isinstance(reset_raw, bool):
                raise Problem(400, "reset 必须为布尔值")
            delta = self.app.state.apply_control_delta(
                dx_mm=body.get("dx_mm", 0.0),
                dy_mm=body.get("dy_mm", 0.0),
                dz_mm=body.get("dz_mm", 0.0),
                delta_deg=body.get("delta_deg", 0.0),
                phase_override=body.get("phase_override"),
                estop=body.get("estop"),
                reset=reset_raw,
                source="operator",
                reason=str(body.get("reason") or ""),
                clamp_step=True,
            )
            return self._reply_json({"ok": True, **delta, "control_delta": delta})

        if path == proto.API_CONTROL_ESTOP:
            self.app.scheduler.require_operator(self._operator_token_header())
            body = self._read_json_body(allow_empty=True)
            reason = str(body.get("reason") or "操作员触发最高优先级急停")[:200]
            # 先置位实时 control_delta.estop=True，毫秒级通知正在轮询的模拟器立刻冻结
            delta = self.app.state.apply_control_delta(estop=True, source="estop", reason=reason)
            res = self.app.scheduler.trigger_estop(reason=reason)
            res["control_delta"] = delta
            return self._reply_json(res)

        # 3. Live 视觉监督大脑控制接口（必须操控口令）
        if path == proto.API_BRAIN_START:
            self.app.scheduler.require_operator(self._operator_token_header())
            body = self._read_json_body(allow_empty=True)
            return self._reply_json(self.app.brain.start(body))

        if path == proto.API_BRAIN_STOP:
            self.app.scheduler.require_operator(self._operator_token_header())
            body = self._read_json_body(allow_empty=True)
            reason = str(body.get("reason") or "操作员停止 Live 大脑")[:200]
            stopped = self.app.brain.stop(reason=reason)
            return self._reply_json({"ok": True, "stopped": stopped, "brain": self.app.brain.get_status()})

        if path == proto.API_BRAIN_COMMAND:
            self.app.scheduler.require_operator(self._operator_token_header())
            body = self._read_json_body()
            text = body.get("text")
            interrupt = bool(body.get("interrupt", True))
            return self._reply_json(self.app.brain.send_command(str(text or ""), interrupt=interrupt))

        if path == API_BRAIN_AUDIO:
            self.app.scheduler.require_operator(self._operator_token_header())
            end_raw = (self._single_param(params, "end") or "").strip().lower()
            end_flag = end_raw in ("1", "true", "yes")
            pcm_bytes = self._read_body_bytes(MAX_AUDIO_CHUNK_BYTES)
            return self._reply_json(self.app.brain.send_audio(pcm_bytes, end_of_stream=end_flag))

        if path == API_BRAIN_PROVIDER:
            self.app.scheduler.require_operator(self._operator_token_header())
            body = self._read_json_body(allow_empty=True)
            return self._reply_json(self.app.brain.configure_provider(body))

        if path == API_BRAIN_CHANNEL:
            self.app.scheduler.require_operator(self._operator_token_header())
            body = self._read_json_body()
            return self._reply_json(self.app.brain.switch_channel(body.get("channel")))

        # 4. 通用日志体检解析（公开只读）
        if path == proto.API_LEGACY_LOG_PARSE:
            ctype = self.headers.get_content_type()
            raw = self._read_body_bytes(MAX_LOG_BYTES * 3 + 128)
            if ctype == "text/plain":
                body = {"text": raw.decode("utf-8-sig", errors="replace")}
            elif ctype in ("application/json", ""):
                try:
                    body = json.loads(raw.decode("utf-8-sig"))
                except (UnicodeDecodeError, ValueError) as exc:
                    raise Problem(400, f"JSON 解析失败: {exc}") from None
            else:
                raise Problem(415, "仅支持 application/json 或 text/plain")
            return self._reply_json(self.app.state.legacy.parse_log(body))

        raise Problem(404, f"未提供 POST 接口: {path}")

    def _handle_request(self, method: str) -> None:
        self.connection.settimeout(15.0)
        self._has_unread_body = False
        if method == "POST":
            if self.headers.get("Transfer-Encoding"):
                self._has_unread_body = True
            else:
                lengths = self.headers.get_all("Content-Length") or []
                if len(lengths) > 1 or (len(lengths) == 1 and lengths[0].strip() != "0"):
                    self._has_unread_body = True
        try:
            parsed = urlsplit(self.path)
            if parsed.scheme or parsed.netloc or parsed.fragment:
                raise Problem(400, "不支持的请求 URI 格式")
            params = parse_qs(parsed.query, keep_blank_values=True, max_num_fields=24)
            path = parsed.path
            if method in ("GET", "HEAD"):
                self._dispatch_get(path, params)
            elif method == "POST":
                self._dispatch_post(path, params)
            else:
                raise Problem(405, f"不支持的 HTTP 方法: {method}")
        except Problem as exc:
            payload = {"error": exc.reason, **exc.extra}
            self._reply_json(payload, status=exc.code)
        except proto.ProtocolValidationError as exc:
            self._reply_json({"error": str(exc)}, status=400)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, TimeoutError):
            self.close_connection = True
        except Exception as exc:
            self._reply_json({"error": f"内部处理异常: {type(exc).__name__}"}, status=500)

    def do_GET(self) -> None:
        self._handle_request("GET")

    def do_HEAD(self) -> None:
        self._handle_request("HEAD")

    def do_POST(self) -> None:
        self._handle_request("POST")


def create_server(
    *,
    bind: str = "127.0.0.1",
    port: int = proto.DEFAULT_HUB_PORT,
    app: HubApplication | None = None,
    **app_kwargs: Any,
) -> HubHTTPServer:
    instance = app or HubApplication(bind=bind, port=port, **app_kwargs)
    return HubHTTPServer((bind, int(port)), HubRequestHandler, instance)


def build_arg_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Embodied Hub 开源具身智能远程指挥舱 HTTP 服务")
    ap.add_argument("--bind", default="127.0.0.1", help="监听地址（默认 127.0.0.1；远程服务器可传 0.0.0.0）")
    ap.add_argument(
        "--port",
        type=int,
        default=proto.DEFAULT_HUB_PORT,
        help=f"监听端口（默认 {proto.DEFAULT_HUB_PORT}）",
    )
    ap.add_argument(
        "--operator-token",
        default=None,
        help="操控模式口令（不传时优先读环境变量 HUB_OPERATOR_TOKEN，否则生成本次随机演示口令）",
    )
    ap.add_argument(
        "--ingest-token",
        default=None,
        help="可选推流保护口令（不传时读环境变量 HUB_INGEST_TOKEN，留空则允许免令牌推流）",
    )
    ap.add_argument(
        "--blackbox-dir",
        default=None,
        help="黑匣子持久化目录（默认 embodied_hub/blackbox）",
    )
    ap.add_argument(
        "--skills-file",
        default=None,
        help="技能注册表 JSON 路径（默认 embodied_hub/skills.json）",
    )
    ap.add_argument(
        "--allow-real-hardware",
        action="store_true",
        help="开放真机硬件技能执行权限（默认关闭，仅在确认物理急停与环境安全后显式开启）",
    )
    ap.add_argument(
        "--brain-provider",
        default=None,
        choices=[
            "openai",
            "gemini_live",
            "local_openai",
            "local_streaming",
            "local_ov25_openai",
            "local_ov25_streaming",
            "auto",
        ],
        help="默认视觉大脑 Provider（不传时读 HUB_BRAIN_PROVIDER；支持 openai / gemini_live / local_openai / auto）",
    )
    ap.add_argument(
        "--openai-base-url",
        default=None,
        help="OpenAI API 或兼容网关地址（默认 https://api.openai.com/v1，不传读 OPENAI_BASE_URL）",
    )
    ap.add_argument(
        "--local-brain-url",
        default=None,
        help="本地 OpenAI 兼容视觉服务端点（如 http://127.0.0.1:8000 或 http://127.0.0.1:11434，不传读 HUB_LOCAL_BRAIN_URL）",
    )
    ap.add_argument(
        "--local-streaming-url",
        default=None,
        help="本地高帧率盯屏服务端点（不传读 OV25_STREAMING_BASE_URL）",
    )
    ap.add_argument(
        "--local-asr-url",
        default=None,
        help="可选本地 OpenAI 兼容 ASR 地址（不传读 LOCAL_ASR_URL）",
    )
    ap.add_argument(
        "--no-brain-fallback",
        action="store_true",
        help="关闭本地视觉引擎不可达/异常时自动降级回退云端引擎（默认开启自动回退）",
    )
    return ap


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    if not (0 <= args.port <= 65535):
        raise SystemExit("port 必须在 0..65535 之间")

    server = create_server(
        bind=args.bind,
        port=args.port,
        operator_token=args.operator_token,
        ingest_token=args.ingest_token,
        blackbox_dir=args.blackbox_dir,
        skills_file=args.skills_file,
        allow_real_hardware=args.allow_real_hardware,
        brain_provider=args.brain_provider,
        openai_base_url=args.openai_base_url,
        local_brain_url=args.local_brain_url,
        local_streaming_url=args.local_streaming_url,
        local_asr_url=args.local_asr_url,
        brain_fallback_to_gemini=(False if args.no_brain_fallback else None),
    )
    app = server.app
    display_host = "127.0.0.1" if args.bind in ("0.0.0.0", "::") else args.bind
    print("=" * 68, flush=True)
    print(f"Embodied Hub v{proto.HUB_VERSION} 已启动", flush=True)
    print(f"  监听地址: http://{args.bind}:{server.server_port}/  (本机访问: http://{display_host}:{server.server_port}/)", flush=True)
    print(f"  黑匣子目录: {app.state.blackbox_dir}", flush=True)
    print(f"  操控鉴权模式: {app.scheduler.operator_auth_mode} | 推流令牌: {'已启用' if app.scheduler.ingest_token else '未启用'}", flush=True)
    if app.scheduler.ephemeral_token_hint:
        print(
            f"  [提示] 未配置 --operator-token / HUB_OPERATOR_TOKEN，本次启动已生成一次性演示口令: "
            f"{app.scheduler.ephemeral_token_hint}",
            flush=True,
        )
    bst = app.brain.get_status()
    print(
        f"  AI 视觉大脑: provider={bst['configured_provider']} | "
        f"OPENAI_API_KEY={'已配置' if bst['openai_api_key_configured'] else '未配置'} | "
        f"GEMINI_API_KEY={'已配置' if app.brain._has_api_key() else '未配置'} | "
        f"local_endpoint={bst['local_endpoint'] or '未配置'}",
        flush=True,
    )
    print("=" * 68, flush=True)

    try:
        server.serve_forever(poll_interval=0.4)
    except KeyboardInterrupt:
        print("\n正在优雅关闭中控台服务...", flush=True)
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
