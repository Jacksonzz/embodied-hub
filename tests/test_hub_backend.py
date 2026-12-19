#!/usr/bin/env python3
"""Embodied Hub 后端全面自动化测试。

覆盖：
1. /api/health 与静态资源托管及路径穿越防线；
2. 实时推流（session / frame + X-Overlay-Json / metric 120点截断 / step / event 自动抓拍 / image / overlay）；
3. 多客户端并发 MJPEG 帧流与 SSE 实时事件流（含心跳）；
4. 黑匣子磁盘落盘、列表/详情复盘与路径穿越 403 拦截；
5. 技能注册中心、参数白名单校验与 4 把安全锁（观摩403/解锁200/预检412/互斥409/E-STOP强杀子进程树）；
6. 多模态视觉监督大脑无 Key 优雅降级、Mock 会话全链路（1fps 抽帧、护栏钳位与拦截、HUD 生成、实时打断、自动休眠与急停联动）；
7. 离线评测回放 judge*.json 扫描、内建通用日志解析与路径越权拒绝。
"""
from __future__ import annotations

import asyncio
import base64
import http.client
import json
import os
from pathlib import Path
import secrets
import shutil
import struct
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from urllib.parse import quote
import zlib

REPO_ROOT = Path(__file__).resolve().parent.parent
SRC_ROOT = REPO_ROOT / "src"
for _p in (SRC_ROOT, REPO_ROOT):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

from embodied_hub import protocol as proto
from embodied_hub.server import HubApplication, create_server
from embodied_hub.state import make_placeholder_jpeg


def _make_minimal_png(width: int = 4, height: int = 4) -> bytes:
    """纯标准库生成合法 PNG 字节（零外部依赖）。"""
    def _chunk(tag: bytes, payload: bytes) -> bytes:
        crc = zlib.crc32(tag + payload) & 0xFFFFFFFF
        return struct.pack(">I", len(payload)) + tag + payload + struct.pack(">I", crc)

    raw_rows = b"".join(b"\x00" + (b"\x10\x80\xf0" * width) for _ in range(height))
    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    return (
        b"\x89PNG\r\n\x1a\n"
        + _chunk(b"IHDR", ihdr)
        + _chunk(b"IDAT", zlib.compress(raw_rows))
        + _chunk(b"IEND", b"")
    )


def _http_request(
    port: int,
    method: str,
    path: str,
    *,
    body: bytes | dict | str | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 8.0,
) -> tuple[int, dict[str, str], bytes]:
    hdrs = dict(headers or {})
    raw_body: bytes | None = None
    if isinstance(body, dict):
        raw_body = json.dumps(body, ensure_ascii=False).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    elif isinstance(body, str):
        raw_body = body.encode("utf-8")
        hdrs.setdefault("Content-Type", "text/plain")
    elif isinstance(body, bytes):
        raw_body = body

    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(method, path, body=raw_body, headers=hdrs)
        resp = conn.getresponse()
        data = resp.read()
        resp_headers = {k.lower(): v for k, v in resp.getheaders()}
        return resp.status, resp_headers, data
    finally:
        conn.close()


def _http_json(
    port: int,
    method: str,
    path: str,
    *,
    body: bytes | dict | str | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict]:
    status, _, data = _http_request(port, method, path, body=body, headers=headers)
    return status, json.loads(data.decode("utf-8"))


# ---------------------------------------------------------------------------
# Mock Gemini Live 异步会话（用于无联网端到端测试 LiveBrainBridge）
# ---------------------------------------------------------------------------

class _MockLiveSession:
    def __init__(self, recorder: dict, script_messages: list | None = None) -> None:
        self.recorder = recorder
        self._queue: asyncio.Queue = asyncio.Queue()
        for msg in (script_messages or []):
            self._queue.put_nowait(msg)

    async def __aenter__(self) -> "_MockLiveSession":
        self.recorder["connected"] = True
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        self.recorder["closed"] = True

    async def send_realtime_input(self, **kwargs) -> None:
        if "video" in kwargs:
            self.recorder["video_frames"].append(kwargs["video"])
        if "text" in kwargs:
            self.recorder["realtime_texts"].append(kwargs["text"])
        if "audio" in kwargs:
            self.recorder.setdefault("audio_chunks", []).append(kwargs["audio"])
        if kwargs.get("audio_stream_end"):
            self.recorder["audio_stream_ends"] = self.recorder.get("audio_stream_ends", 0) + 1
            # 模拟 Hybrid VAD 触发后返回用户语音转写 + 24kHz AI 语音分片
            if self.recorder.get("reply_on_audio_end"):
                pcm_parts = self.recorder["reply_on_audio_end"]
                await self._queue.put(
                    SimpleNamespace(
                        server_content=SimpleNamespace(
                            input_transcription=SimpleNamespace(text="请帮我把", finished=False),
                            model_turn=None,
                            output_transcription=None,
                            interrupted=False,
                            turn_complete=False,
                        ),
                        tool_call=None,
                    )
                )
                await self._queue.put(
                    SimpleNamespace(
                        server_content=SimpleNamespace(
                            input_transcription=SimpleNamespace(text="鸟嘴压低五毫米", finished=True),
                            model_turn=SimpleNamespace(
                                parts=[
                                    SimpleNamespace(
                                        inline_data=SimpleNamespace(
                                            data=chunk,
                                            mime_type="audio/pcm;rate=24000",
                                        )
                                    )
                                    for chunk in pcm_parts
                                ]
                            ),
                            output_transcription=SimpleNamespace(text="收到，正在请求压低五毫米。"),
                            interrupted=False,
                            turn_complete=True,
                        ),
                        tool_call=None,
                    )
                )

    async def send_client_content(self, **kwargs) -> None:
        self.recorder["interrupt_calls"].append(kwargs)
        # 模拟模型被实时打断并立刻回复
        await self._queue.put(
            SimpleNamespace(
                server_content=SimpleNamespace(
                    model_turn=None,
                    output_transcription=SimpleNamespace(text="收到人工打断指令，立即悬停保持。"),
                    interrupted=True,
                    turn_complete=True,
                ),
                tool_call=None,
            )
        )

    async def send_tool_response(self, *, function_responses) -> None:
        self.recorder["tool_responses"].extend(function_responses)

    async def receive(self):
        while True:
            msg = await self._queue.get()
            if msg is None:
                break
            yield msg


class HubBackendTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = Path(tempfile.mkdtemp(prefix="embodied_hub_test_"))
        self.blackbox_dir = self.tmpdir / "blackbox"
        self.static_dir = self.tmpdir / "static"
        self.static_dir.mkdir(parents=True, exist_ok=True)
        (self.static_dir / "index.html").write_text("<html><body>HUB-TEST-OK</body></html>", encoding="utf-8")
        (self.static_dir / "app.js").write_text("console.log('ok');", encoding="utf-8")

        # 动态随机生成本次测试专用操控口令，源码零静态明文口令
        self.op_token = f"test-op-{secrets.token_hex(6)}"
        self.sample_jpeg = make_placeholder_jpeg("test")
        self.sample_png = _make_minimal_png(6, 6)

        # 默认启动被测服务（随机空闲端口）
        self.server = None
        self.server_thread = None

    def tearDown(self) -> None:
        self._stop_server()
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def _start_server(self, **kwargs) -> int:
        app_kwargs = {
            "repo_root": REPO_ROOT,
            "static_dir": self.static_dir,
            "blackbox_dir": self.blackbox_dir,
            "operator_token": self.op_token,
            "sse_heartbeat_s": 0.35,
        }
        app_kwargs.update(kwargs)
        app = HubApplication(bind="127.0.0.1", port=0, **app_kwargs)
        self.server = create_server(bind="127.0.0.1", port=0, app=app)
        self.server_thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        self.server_thread.start()
        return self.server.server_port

    def _stop_server(self) -> None:
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()
            self.server = None
        if self.server_thread is not None:
            self.server_thread.join(timeout=3.0)
            self.server_thread = None

    # ------------------------------------------------------------------
    # 1. 健康检查 + 静态托管 + 静态穿越拦截
    # ------------------------------------------------------------------

    def test_health_and_static_security(self) -> None:
        port = self._start_server()
        code, data = _http_json(port, "GET", proto.API_HEALTH)
        self.assertEqual(code, 200)
        self.assertEqual(data["status"], "ok")
        self.assertEqual(data["port"], port)
        self.assertTrue(data["operator_auth_enabled"])
        self.assertNotIn(self.op_token, json.dumps(data))

        code, _, html = _http_request(port, "GET", "/")
        self.assertEqual(code, 200)
        self.assertIn(b"HUB-TEST-OK", html)

        code, _, js = _http_request(port, "GET", "/static/app.js")
        self.assertEqual(code, 200)
        self.assertIn(b"console.log", js)

        # 路径穿越必须拒绝
        for evil in (
            "/static/../server.py",
            "/static/..%2fskills.json",
            "/static/%2e%2e/server.py",
            "/static/secret.py",
        ):
            code, _, _ = _http_request(port, "GET", evil)
            self.assertIn(code, (403, 404), f"路径 {evil} 应被拒绝，实际返回 {code}")

    # ------------------------------------------------------------------
    # 2. 推流全原语 + 120点截断 + 多客户端并发 MJPEG + SSE + 黑匣子
    # ------------------------------------------------------------------

    def test_telemetry_mjpeg_sse_and_blackbox(self) -> None:
        port = self._start_server()

        # 开启会话
        code, sres = _http_json(
            port,
            "POST",
            proto.API_LIVE_SESSION,
            body={
                "session_id": "sess_demo_001",
                "task_name": "双臂拉花演练",
                "source": "unit_test",
                "steps": [
                    {"id": "s1", "label": "阶段1 抓杯", "status": "running"},
                    {"id": "s2", "label": "阶段2 对嘴", "status": "pending"},
                ],
                "meta": {"pattern": "heart"},
            },
        )
        self.assertEqual(code, 200)
        self.assertEqual(sres["session_id"], "sess_demo_001")

        # 推送带 X-Overlay-Json 头的视频帧
        ov_header = proto.encode_overlay_header(
            {
                "channel": "head",
                "boxes": [{"x": 0.2, "y": 0.3, "w": 0.4, "h": 0.4, "label": "杯口", "color": "#22d3ee"}],
                "hud_note": "初始对准中",
            },
            mode="base64",
        )
        code, fres = _http_json(
            port,
            "POST",
            f"{proto.API_LIVE_FRAME}?channel=head&session_id=sess_demo_001&fps=10",
            body=self.sample_jpeg,
            headers={"Content-Type": "image/jpeg", proto.HEADER_OVERLAY_JSON: ov_header},
        )
        self.assertEqual(code, 200)
        self.assertEqual(fres["seq"], 1)

        # 非 JPEG 帧拒绝 415
        code, _ = _http_json(
            port,
            "POST",
            f"{proto.API_LIVE_FRAME}?channel=head",
            body=b"NOT_A_JPEG_FILE",
            headers={"Content-Type": "image/jpeg"},
        )
        self.assertEqual(code, 415)

        # 单帧拉取与占位帧验证
        code, hdrs, jpg = _http_request(port, "GET", f"{proto.API_LIVE_FRAME_JPG}?channel=head")
        self.assertEqual(code, 200)
        self.assertTrue(jpg.startswith(b"\xff\xd8"))
        self.assertEqual(hdrs.get("x-frame-seq"), "1")

        code, hdrs, placeholder = _http_request(port, "GET", f"{proto.API_LIVE_FRAME_JPG}?channel=unused_cam")
        self.assertEqual(code, 200)
        self.assertEqual(hdrs.get("x-hub-placeholder"), "1")
        self.assertTrue(placeholder.startswith(b"\xff\xd8"))

        # 并发 2 路 MJPEG 客户端拉流，同时后台推新帧唤醒 Condition
        mjpeg_results: list[bytes] = []

        def _consume_mjpeg() -> None:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=6.0)
            try:
                conn.request("GET", f"{proto.API_LIVE_STREAM_MJPG}?channel=head&max_frames=3")
                resp = conn.getresponse()
                self.assertEqual(resp.status, 200)
                self.assertIn("multipart/x-mixed-replace", resp.getheader("Content-Type", ""))
                mjpeg_results.append(resp.read())
            finally:
                conn.close()

        t1 = threading.Thread(target=_consume_mjpeg)
        t2 = threading.Thread(target=_consume_mjpeg)
        t1.start()
        t2.start()
        time.sleep(0.15)
        for _ in range(3):
            _http_request(
                port,
                "POST",
                f"{proto.API_LIVE_FRAME}?channel=head&fps=12",
                body=self.sample_jpeg,
                headers={"Content-Type": "image/jpeg"},
            )
            time.sleep(0.05)
        t1.join(timeout=5.0)
        t2.join(timeout=5.0)
        self.assertEqual(len(mjpeg_results), 2)
        for stream_bytes in mjpeg_results:
            self.assertGreaterEqual(stream_bytes.count(b"--frame\r\n"), 3)
            self.assertIn(b"\xff\xd8", stream_bytes)

        # SSE 客户端验证初始快照 + 实时事件 + 心跳 ping
        sse_chunks: list[bytes] = []

        def _consume_sse() -> None:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=6.0)
            try:
                conn.request("GET", f"{proto.API_LIVE_EVENTS_SSE}?max_events=3")
                resp = conn.getresponse()
                self.assertEqual(resp.status, 200)
                self.assertIn("text/event-stream", resp.getheader("Content-Type", ""))
                sse_chunks.append(resp.read())
            finally:
                conn.close()

        tsse = threading.Thread(target=_consume_sse)
        tsse.start()
        time.sleep(0.5)  # 故意超过 0.35s 心跳间隔以触发 : ping

        # 推送 step + warn event（带自动抓拍）+ image + overlay
        code, _ = _http_json(
            port,
            "POST",
            proto.API_LIVE_EVENT,
            body={"kind": "step", "payload": {"step_id": "s1", "status": "done", "detail": "已夹稳"}},
        )
        self.assertEqual(code, 200)

        code, evres = _http_json(
            port,
            "POST",
            proto.API_LIVE_EVENT,
            body={
                "kind": "event",
                "payload": {
                    "level": "warn",
                    "title": "Stage 5A 松爪卡在 31.8mm 超时",
                    "reason": "未达 48mm 放行门禁",
                    "hint": "请检查右爪指尖是否顶住把手",
                    "step_id": "s2",
                    "capture_channel": "head",
                },
            },
        )
        self.assertEqual(code, 200)
        self.assertIsNotNone(evres["event"]["snapshot_id"])
        auto_snap_id = evres["event"]["snapshot_id"]

        tsse.join(timeout=5.0)
        self.assertEqual(len(sse_chunks), 1)
        sse_text = sse_chunks[0].decode("utf-8")
        self.assertIn("event: state_patch", sse_text)
        self.assertIn(": ping", sse_text)

        # 推送 PNG 诊断快照并通过 /api/live/snapshot 读取
        code, imgres = _http_json(
            port,
            "POST",
            proto.API_LIVE_EVENT,
            body={
                "kind": "image",
                "payload": {
                    "tag": "air_servo_diag",
                    "caption": "对嘴视觉复拍图",
                    "severity": "info",
                    "mime": "image/png",
                    "data_b64": base64.b64encode(self.sample_png).decode("ascii"),
                },
            },
        )
        self.assertEqual(code, 200)
        png_snap_id = imgres["snapshot"]["id"]

        code, hdrs, snap_bytes = _http_request(
            port,
            "GET",
            f"{proto.API_LIVE_SNAPSHOT}?session_id=sess_demo_001&id={quote(png_snap_id)}",
        )
        self.assertEqual(code, 200)
        self.assertEqual(hdrs.get("content-type"), "image/png")
        self.assertTrue(snap_bytes.startswith(b"\x89PNG\r\n\x1a\n"))

        # 验证自动抓拍的 JPEG 快照同样可读
        code, hdrs, auto_bytes = _http_request(
            port,
            "GET",
            f"{proto.API_LIVE_SNAPSHOT}?session_id=sess_demo_001&id={quote(auto_snap_id)}",
        )
        self.assertEqual(code, 200)
        self.assertEqual(hdrs.get("content-type"), "image/jpeg")

        # 推送 130 个指标点，验证内存和黑匣子均截断为最近 120 点
        for idx in range(130):
            code, _ = _http_json(
                port,
                "POST",
                proto.API_LIVE_EVENT,
                body={
                    "kind": "metric",
                    "payload": {
                        "items": [
                            {
                                "key": "right_width_mm",
                                "label": "右爪开度",
                                "value": round(30.0 + idx * 0.1, 2),
                                "unit": "mm",
                                "expect": ">= 48 mm",
                                "level": "ok" if idx > 100 else "warn",
                            }
                        ]
                    },
                },
            )
            self.assertEqual(code, 200)

        # 验证 /api/live/state 完整性
        code, st = _http_json(port, "GET", proto.API_LIVE_STATE)
        self.assertEqual(code, 200)
        self.assertEqual(st["session"]["session_id"], "sess_demo_001")
        self.assertEqual(len(st["metric_history"]["right_width_mm"]), 120)
        self.assertEqual(st["active_alert"]["level"], "warn")
        self.assertIn("head", st["overlays"])
        self.assertEqual(st["overlays"]["head"]["hud_note"], "初始对准中")

        # 验证黑匣子磁盘文件落盘 + REST 读取
        sdir = self.blackbox_dir / "sess_demo_001"
        self.assertTrue((sdir / "session.json").is_file())
        self.assertTrue((sdir / "events.jsonl").is_file())
        self.assertTrue((sdir / "metrics.jsonl").is_file())
        self.assertTrue((sdir / "snapshots" / png_snap_id).is_file())

        code, bblist = _http_json(port, "GET", proto.API_BLACKBOX_SESSIONS)
        self.assertEqual(code, 200)
        self.assertEqual(len(bblist["sessions"]), 1)
        self.assertEqual(bblist["sessions"][0]["session_id"], "sess_demo_001")
        self.assertEqual(bblist["sessions"][0]["alert_count"], 1)

        code, bbdetail = _http_json(port, "GET", f"{proto.API_BLACKBOX_SESSION}?id=sess_demo_001")
        self.assertEqual(code, 200)
        self.assertEqual(len(bbdetail["metric_history"]["right_width_mm"]), 120)
        self.assertGreaterEqual(len(bbdetail["snapshots"]), 2)

        # 黑匣子与快照路径穿越防御
        for evil_q in (
            f"{proto.API_BLACKBOX_SESSION}?id=../skills.json",
            f"{proto.API_BLACKBOX_SESSION}?id=..%2f..%2fetc",
            f"{proto.API_LIVE_SNAPSHOT}?session_id=..&id=server.py",
            f"{proto.API_LIVE_SNAPSHOT}?session_id=sess_demo_001&id=../../skills.json",
        ):
            code, _ = _http_json(port, "GET", evil_q)
            self.assertEqual(code, 403, f"越权请求 {evil_q} 应返回 403，实际 {code}")

    # ------------------------------------------------------------------
    # 3. 推流令牌保护验证
    # ------------------------------------------------------------------

    def test_ingest_token_protection(self) -> None:
        ingest_tok = f"ing-{secrets.token_hex(6)}"
        port = self._start_server(ingest_token=ingest_tok)

        code, _ = _http_json(port, "POST", proto.API_LIVE_SESSION, body={"task_name": "无令牌"})
        self.assertEqual(code, 403)

        code, _ = _http_json(
            port,
            "POST",
            proto.API_LIVE_SESSION,
            body={"task_name": "带令牌"},
            headers={proto.HEADER_INGEST_TOKEN: ingest_tok},
        )
        self.assertEqual(code, 200)

    # ------------------------------------------------------------------
    # 4. 4 把安全锁：观摩403 / 解锁 / 参数白名单 / 预检412 / 互斥409 / E-STOP 强杀
    # ------------------------------------------------------------------

    def test_four_safety_locks_and_estop_kill(self) -> None:
        # 构造测试用 skills.json（含长睡眠任务 + 预检门禁任务 + 禁用真机任务）
        sleeper = self.tmpdir / "sleep_worker.py"
        sleeper.write_text(
            "import sys, time\n"
            "print('WORKER_STARTED', sys.argv[1:], flush=True)\n"
            "for i in range(60):\n"
            "    time.sleep(0.2)\n",
            encoding="utf-8",
        )
        skills_cfg = {
            "version": "1.0",
            "skills": [
                {
                    "id": "test_sleep",
                    "name": "测试长驻任务",
                    "category": "test",
                    "enabled": True,
                    "requires_real_hardware": False,
                    "preflight_required": False,
                    "cwd": ".",
                    "required_files": ["sleep_worker.py"],
                    "command_template": ["{python}", "-B", "sleep_worker.py"],
                    "params": [
                        {
                            "name": "mode",
                            "label": "模式",
                            "type": "select",
                            "default": "fast",
                            "options": ["fast", "slow"],
                            "cli_flag": "--mode",
                        },
                        {
                            "name": "count",
                            "label": "次数",
                            "type": "integer",
                            "default": 5,
                            "min": 1,
                            "max": 10,
                            "cli_flag": "--count",
                        },
                        {
                            "name": "flag",
                            "label": "开关",
                            "type": "boolean",
                            "default": False,
                            "cli_flag": "--flag",
                        },
                    ],
                },
                {
                    "id": "need_preflight",
                    "name": "需预检任务",
                    "category": "test",
                    "enabled": True,
                    "requires_real_hardware": False,
                    "preflight_required": True,
                    "cwd": ".",
                    "required_files": ["sleep_worker.py"],
                    "command_template": ["{python}", "-B", "sleep_worker.py"],
                    "params": [],
                },
                {
                    "id": "disabled_hw",
                    "name": "禁用真机技能",
                    "category": "hardware",
                    "enabled": False,
                    "requires_real_hardware": True,
                    "preflight_required": True,
                    "disabled_reason": "需真机开机后启用",
                    "cwd": ".",
                    "command_template": ["{python}", "-B", "sleep_worker.py"],
                    "params": [],
                },
            ],
        }
        skills_path = self.tmpdir / "skills.json"
        skills_path.write_text(json.dumps(skills_cfg, ensure_ascii=False), encoding="utf-8")

        port = self._start_server(repo_root=self.tmpdir, skills_file=skills_path)
        auth_hdr = {proto.HEADER_OPERATOR_TOKEN: self.op_token}

        # 锁 ①：观摩模式未带口令或错口令一律 403
        code, _ = _http_json(port, "POST", proto.API_CONTROL_RUN, body={"skill_id": "test_sleep"})
        self.assertEqual(code, 403)
        code, _ = _http_json(port, "POST", proto.API_CONTROL_STOP, body={})
        self.assertEqual(code, 403)
        code, _ = _http_json(port, "POST", proto.API_CONTROL_ESTOP, body={})
        self.assertEqual(code, 403)
        code, ubad = _http_json(port, "POST", proto.API_CONTROL_UNLOCK, body={"token": "wrong-token"})
        self.assertEqual(code, 403)
        self.assertFalse(ubad["unlocked"])

        # 正确口令解锁
        code, uok = _http_json(port, "POST", proto.API_CONTROL_UNLOCK, body={"token": self.op_token})
        self.assertEqual(code, 200)
        self.assertTrue(uok["unlocked"])

        # 锁 ③：禁用真机技能返回 403；预检门禁未确认返回 412；参数白名单防注入返回 400
        code, _ = _http_json(port, "POST", proto.API_CONTROL_RUN, body={"skill_id": "disabled_hw"}, headers=auth_hdr)
        self.assertEqual(code, 403)

        code, _ = _http_json(
            port,
            "POST",
            proto.API_CONTROL_RUN,
            body={"skill_id": "need_preflight", "preflight_confirmed": False},
            headers=auth_hdr,
        )
        self.assertEqual(code, 412)

        # 非法枚举 / 越界整数 / 未知注入参数全拒 400
        for bad_params in (
            {"mode": "evil;whoami"},
            {"count": 999},
            {"count": True},
            {"unknown_inject": "--exec"},
        ):
            code, _ = _http_json(
                port,
                "POST",
                proto.API_CONTROL_RUN,
                body={"skill_id": "test_sleep", "params": bad_params},
                headers=auth_hdr,
            )
            self.assertEqual(code, 400, f"非法参数 {bad_params} 应返回 400，实际 {code}")

        # 启动合法任务
        code, run_res = _http_json(
            port,
            "POST",
            proto.API_CONTROL_RUN,
            body={"skill_id": "test_sleep", "params": {"mode": "slow", "count": 3, "flag": True}},
            headers=auth_hdr,
        )
        self.assertEqual(code, 200)
        pid = run_res["job"]["pid"]
        self.assertIsInstance(pid, int)

        # 锁 ②：全局任务互斥锁，重复启动严格返回 409
        code, conflict = _http_json(
            port,
            "POST",
            proto.API_CONTROL_RUN,
            body={"skill_id": "test_sleep"},
            headers=auth_hdr,
        )
        self.assertEqual(code, 409)
        self.assertIsNotNone(conflict.get("running_job"))

        # 推一帧供急停抓拍留证
        _http_request(
            port,
            "POST",
            f"{proto.API_LIVE_FRAME}?channel=head",
            body=self.sample_jpeg,
            headers={"Content-Type": "image/jpeg"},
        )

        # 锁 ④：最高优先级 E-STOP 立即强杀子进程并点亮全局急停告警
        code, estop_res = _http_json(
            port,
            "POST",
            proto.API_CONTROL_ESTOP,
            body={"reason": "自动化测试触发急停"},
            headers=auth_hdr,
        )
        self.assertEqual(code, 200)
        self.assertTrue(estop_res["estop_active"])
        self.assertEqual(len(estop_res["killed_jobs"]), 1)
        self.assertEqual(estop_res["killed_jobs"][0]["pid"], pid)

        code, state_after = _http_json(port, "GET", proto.API_LIVE_STATE)
        self.assertEqual(code, 200)
        self.assertFalse(state_after["scheduler"]["locked"])
        self.assertTrue(state_after["scheduler"]["estop_active"])
        self.assertEqual(state_after["active_alert"]["level"], "estop")
        self.assertIsNotNone(state_after["active_alert"]["snapshot_id"])

        # 验证已确认 preflight_confirmed=True 后可启动 need_preflight，随后优雅 stop
        code, pf_res = _http_json(
            port,
            "POST",
            proto.API_CONTROL_RUN,
            body={"skill_id": "need_preflight", "preflight_confirmed": True},
            headers=auth_hdr,
        )
        self.assertEqual(code, 200)
        code, stop_res = _http_json(port, "POST", proto.API_CONTROL_STOP, body={}, headers=auth_hdr)
        self.assertEqual(code, 200)
        self.assertTrue(stop_res["stopped"])

    def test_default_skills_json_and_offline_preflight_skill(self) -> None:
        """验证仓库默认 skills.json 4 项预置技能及真机默认禁用约束，并实跑 offline_self_check。"""
        port = self._start_server()
        code, data = _http_json(port, "GET", proto.API_SKILLS)
        self.assertEqual(code, 200)
        by_id = {s["id"]: s for s in data["skills"]}
        for expected in (
            "demo_bimanual_sim",
            "demo_fault_drill",
            "offline_self_check",
            "real_robot_template",
        ):
            self.assertIn(expected, by_id)

        self.assertFalse(by_id["real_robot_template"]["enabled"])
        self.assertTrue(by_id["real_robot_template"]["requires_real_hardware"])

        prep = self.server.app.registry.prepare_command(
            "demo_bimanual_sim",
            {"pattern": "circle", "fps": 10, "duration": 30, "inject_fault": True},
            monitor_url="http://127.0.0.1:8788",
        )
        self.assertIn("embodied_hub.demo_sim", prep.argv)
        self.assertIn("--pattern", prep.argv)
        self.assertIn("circle", prep.argv)
        self.assertIn("--inject-fault", prep.argv)

        # 实跑纯只读离线体检技能
        auth_hdr = {proto.HEADER_OPERATOR_TOKEN: self.op_token}
        code, res = _http_json(
            port,
            "POST",
            proto.API_CONTROL_RUN,
            body={"skill_id": "offline_self_check"},
            headers=auth_hdr,
        )
        self.assertEqual(code, 200)
        # 等待短跑自检完成
        for _ in range(40):
            _, st = _http_json(port, "GET", proto.API_SKILLS)
            if not st["locked"]:
                break
            time.sleep(0.1)
        self.assertFalse(st["locked"])
        self.assertEqual(st["scheduler"]["last_job"]["returncode"], 0)

    # ------------------------------------------------------------------
    # 5. Live 视觉大脑：无 Key 优雅降级 + Mock 桥接端到端实测
    # ------------------------------------------------------------------

    def test_live_brain_graceful_without_api_key(self) -> None:
        old_key = os.environ.pop("GEMINI_API_KEY", None)
        old_openai_key = os.environ.pop("OPENAI_API_KEY", None)
        try:
            port = self._start_server()
            code, st = _http_json(port, "GET", proto.API_BRAIN_STATUS)
            self.assertEqual(code, 200)
            self.assertFalse(st["api_key_configured"])
            self.assertFalse(st["openai_api_key_configured"])
            self.assertFalse(st["running"])

            auth_hdr = {proto.HEADER_OPERATOR_TOKEN: self.op_token}
            code, err = _http_json(
                port,
                "POST",
                proto.API_BRAIN_START,
                body={"provider": "gemini_live", "model": "gemini-3.8-live", "channel": "head"},
                headers=auth_hdr,
            )
            expected_gemini_code = 400 if st.get("sdk_installed") else 503
            self.assertEqual(code, expected_gemini_code)
            self.assertFalse(err["api_key_configured"])

            code2, err2 = _http_json(
                port,
                "POST",
                proto.API_BRAIN_START,
                body={"provider": "openai", "model": "gpt-4o-mini", "channel": "head"},
                headers=auth_hdr,
            )
            self.assertEqual(code2, 400)
            self.assertFalse(err2["openai_api_key_configured"])
        finally:
            if old_key is not None:
                os.environ["GEMINI_API_KEY"] = old_key
            if old_openai_key is not None:
                os.environ["OPENAI_API_KEY"] = old_openai_key

    def test_live_brain_mock_bridge_guard_hud_interrupt_and_autosleep(self) -> None:
        recorder = {
            "connected": False,
            "closed": False,
            "video_frames": [],
            "realtime_texts": [],
            "interrupt_calls": [],
            "tool_responses": [],
        }
        scripted = [
            SimpleNamespace(
                server_content=SimpleNamespace(
                    model_turn=None,
                    output_transcription=SimpleNamespace(text="观察到末端目标偏右，正在执行安全限幅微调。"),
                    interrupted=False,
                    turn_complete=True,
                ),
                tool_call=SimpleNamespace(
                    function_calls=[
                        # 故意传入越界 +500mm，验证护栏钳位到 +10.0mm
                        SimpleNamespace(id="c1", name="nudge_xy", args={"dx_mm": 500.0, "dy_mm": -4.0, "reason": "对准杯心"}),
                        # 故意传入非法阶段，验证护栏拦截
                        SimpleNamespace(id="c2", name="switch_phase", args={"phase": "unsafe_mode", "reason": "非法测试"}),
                    ]
                ),
            )
        ]

        def _factory(_opts):
            return _MockLiveSession(recorder, scripted)

        port = self._start_server(brain_session_factory=_factory)
        auth_hdr = {proto.HEADER_OPERATOR_TOKEN: self.op_token}

        # 先推一帧 head 图像供大脑抽取
        _http_request(
            port,
            "POST",
            f"{proto.API_LIVE_FRAME}?channel=head",
            body=self.sample_jpeg,
            headers={"Content-Type": "image/jpeg"},
        )

        # 未带口令拒绝启动
        code, _ = _http_json(port, "POST", proto.API_BRAIN_START, body={"channel": "head"})
        self.assertEqual(code, 403)

        # 带口令启动 Mock Live 大脑（设置 3.5s 自动休眠，留足慢速 CI 虚拟机调度余量）
        code, start_res = _http_json(
            port,
            "POST",
            proto.API_BRAIN_START,
            body={
                "model": "gemini-4-live",
                "channel": "head",
                "fps": 2.0,
                "roi": "0.1,0.1,0.9,0.9",
                "max_seconds": 3.5,
            },
            headers=auth_hdr,
        )
        self.assertEqual(code, 200)
        self.assertTrue(start_res["brain"]["running"])

        # 等待抽帧、字幕与护栏工具回执完成
        for _ in range(30):
            _, bst = _http_json(port, "GET", proto.API_BRAIN_STATUS)
            if len(bst["recent_actions"]) >= 2 and bst["frames_sent"] >= 1:
                break
            time.sleep(0.08)

        self.assertTrue(recorder["connected"])
        self.assertGreaterEqual(len(recorder["video_frames"]), 1)
        self.assertEqual(len(bst["recent_actions"]), 2)
        # 验证安全护栏：nudge_xy 越界钳位到 +10.0，switch_phase 非法拦截
        a1, a2 = bst["recent_actions"][0], bst["recent_actions"][1]
        self.assertTrue(a1["allowed"])
        self.assertEqual(a1["safe_args"]["dx_mm"], 10.0)
        self.assertFalse(a2["allowed"])

        # 验证实时发送打断指令
        code, cmd_res = _http_json(
            port,
            "POST",
            proto.API_BRAIN_COMMAND,
            body={"text": "停！先悬停", "interrupt": True},
            headers=auth_hdr,
        )
        self.assertEqual(code, 200)
        self.assertEqual(len(recorder["interrupt_calls"]), 1)

        # 验证大脑联动在 state.overlays 生成了 HUD 叠加标注
        _, full_st = _http_json(port, "GET", proto.API_LIVE_STATE)
        self.assertIn("head", full_st["overlays"])
        self.assertTrue(full_st["overlays"]["head"]["hud_note"])

        # 等待 3.5s 防空烧自动休眠生效
        for _ in range(60):
            _, bst2 = _http_json(port, "GET", proto.API_BRAIN_STATUS)
            if not bst2["running"]:
                break
            time.sleep(0.1)
        self.assertFalse(bst2["running"])
        self.assertIn("自动休眠", bst2.get("stop_reason") or "")

    # ------------------------------------------------------------------
    # 6. 向下兼容历史擂台回放与拉花 V2 日志解析 + 路径越权拒绝
    # ------------------------------------------------------------------

    def test_legacy_arena_and_log_parse_with_security(self) -> None:
        # 在临时根目录下准备模拟仓库结构（使用内建通用日志解析器 + artifacts + logs）
        fake_root = self.tmpdir / "fake_repo"

        arena_dir = fake_root / "artifacts" / "demo_arena"
        frames_dir = arena_dir / "frames" / "seed_42"
        frames_dir.mkdir(parents=True)
        (frames_dir / "obs_step_0.png").write_bytes(self.sample_png)
        (frames_dir / "obs_step_1.png").write_bytes(self.sample_png)
        (arena_dir / "judge_seed42.json").write_text(
            json.dumps(
                {
                    "seed": 42,
                    "VERDICT": "PASS",
                    "sim_time_s": 4.2,
                    "total_actions": 2,
                    "action_history": ["approach", "lift"],
                    "gates": {"lift_ge_100mm": True, "held_at_least_1_5s": True},
                    "final_metrics": {"lift_mm": 115.0, "hold_dur_s": 1.8},
                }
            ),
            encoding="utf-8",
        )

        logs_dir = fake_root / "logs"
        logs_dir.mkdir(parents=True)
        sample_log = (
            "[00:00:01.000] [stage1] approach err=3.2mm elapsed=1.5s\n"
            "[00:00:02.500] [stage2] grasp err=1.4mm elapsed=2.1s\n"
            "[00:00:04.000] exit=0\n"
        )
        (logs_dir / "robot_sample.log").write_text(sample_log, encoding="utf-8")

        port = self._start_server(repo_root=fake_root)

        # 扫描历史擂台
        code, arena = _http_json(port, "GET", proto.API_LEGACY_ARENA_RUNS)
        self.assertEqual(code, 200)
        self.assertEqual(len(arena["runs"]), 1)
        self.assertEqual(arena["runs"][0]["verdict"], "PASS")
        self.assertEqual(len(arena["runs"][0]["frames"]), 2)
        frame_rel = arena["runs"][0]["frames"][0]["path"]

        # 白名单回放帧读取成功
        code, hdrs, png = _http_request(port, "GET", f"{proto.API_LEGACY_ARENA_FRAME}?path={quote(frame_rel)}")
        self.assertEqual(code, 200)
        self.assertEqual(hdrs.get("content-type"), "image/png")
        self.assertTrue(png.startswith(b"\x89PNG\r\n\x1a\n"))

        # 越权/穿越帧读取严格拒为 403
        for evil in ("../../etc/passwd", "artifacts/demo_arena/judge_seed42.json", "../skills.json"):
            code, _ = _http_json(port, "GET", f"{proto.API_LEGACY_ARENA_FRAME}?path={quote(evil)}")
            self.assertEqual(code, 403)

        # 扫描并解析 logs/ 下的通用机器人日志
        code, lfiles = _http_json(port, "GET", proto.API_LEGACY_LOG_FILES)
        self.assertEqual(code, 200)
        self.assertIn("logs/robot_sample.log", lfiles["files"])

        code, parsed_by_path = _http_json(
            port,
            "POST",
            proto.API_LEGACY_LOG_PARSE,
            body={"path": "logs/robot_sample.log"},
        )
        self.assertEqual(code, 200)
        self.assertEqual(parsed_by_path["verdict"], "PASS")
        self.assertEqual(parsed_by_path["summary"]["stage_count"], 2)

        code, parsed_by_plain = _http_json(
            port,
            "POST",
            proto.API_LEGACY_LOG_PARSE,
            body=sample_log,
            headers={"Content-Type": "text/plain"},
        )
        self.assertEqual(code, 200)
        self.assertEqual(parsed_by_plain["verdict"], "PASS")

        # 试图通过 log/parse 读取仓库外或非 logs 目录文件拒为 403
        for evil_log in ("src/embodied_hub/server.py", "../outside.txt", "logs/../../etc/passwd"):
            code, _ = _http_json(port, "POST", proto.API_LEGACY_LOG_PARSE, body={"path": evil_log})
            self.assertEqual(code, 403)

    # ------------------------------------------------------------------
    # 7. 边界校验：超限帧 413、URL 编码 Overlay、坐标钳位、脑控 Estop 联动与默认随机口令
    # ------------------------------------------------------------------

    def test_limits_overlay_clamping_and_ephemeral_token(self) -> None:
        old_env_tok = os.environ.pop("HUB_OPERATOR_TOKEN", None)
        try:
            # 不传 operator_token 时自动生成随机一次性演示口令
            port = self._start_server(operator_token=None)
            hint = self.server.app.scheduler.ephemeral_token_hint
            self.assertIsNotNone(hint)
            self.assertEqual(self.server.app.scheduler.operator_auth_mode, "ephemeral_local")

            # /api/health 绝不泄露口令明文
            code, health = _http_json(port, "GET", proto.API_HEALTH)
            self.assertEqual(code, 200)
            self.assertNotIn(hint, json.dumps(health))

            # 用随机一次性口令可成功解锁
            code, unlock_ok = _http_json(port, "POST", proto.API_CONTROL_UNLOCK, body={"token": hint})
            self.assertEqual(code, 200)
            self.assertTrue(unlock_ok["unlocked"])

            # 超大帧（> 2 MiB）必须返回 413 且返回 Connection: close（防止 Windows TCP RST）
            oversized = b"\xff\xd8" + (b"\x00" * (proto.DEFAULT_FRAME_MAX_BYTES + 16))
            code, hdrs, raw_413 = _http_request(
                port,
                "POST",
                f"{proto.API_LIVE_FRAME}?channel=head",
                body=oversized,
                headers={"Content-Type": "image/jpeg"},
            )
            self.assertEqual(code, 413)
            self.assertEqual(hdrs.get("connection"), "close")
            self.assertIn("error", json.loads(raw_413.decode("utf-8")))

            # 带请求体但未带操控口令被提前拒 403 时，也应返回 Connection: close 防 Keep-Alive 污染
            code, hdrs403, _ = _http_request(
                port,
                "POST",
                proto.API_CONTROL_RUN,
                body={"skill_id": "offline_latte_preflight", "params": {}},
            )
            self.assertEqual(code, 403)
            self.assertEqual(hdrs403.get("connection"), "close")

            # URL 编码 X-Overlay-Json + 越界坐标自动钳位到 [0.0, 1.0]
            url_ov = proto.encode_overlay_header(
                {
                    "channel": "head",
                    "boxes": [{"x": -0.5, "y": 1.7, "w": 0.3, "h": 0.2, "label": "越界测试"}],
                    "hud_note": "URL编码HUD",
                },
                mode="url",
            )
            code, _ = _http_json(
                port,
                "POST",
                f"{proto.API_LIVE_FRAME}?channel=head",
                body=self.sample_jpeg,
                headers={"Content-Type": "image/jpeg", proto.HEADER_OVERLAY_JSON: url_ov},
            )
            self.assertEqual(code, 200)

            code, st = _http_json(port, "GET", proto.API_LIVE_STATE)
            self.assertEqual(code, 200)
            box = st["overlays"]["head"]["boxes"][0]
            self.assertEqual(box["x"], 0.0)
            self.assertEqual(box["y"], 1.0)
            self.assertEqual(st["overlays"]["head"]["hud_note"], "URL编码HUD")

            # 不存在的黑匣子会话返回 404；Live 大脑未运行时发指令返回 409
            code, _ = _http_json(port, "GET", f"{proto.API_BLACKBOX_SESSION}?id=nonexistent_sess_999")
            self.assertEqual(code, 404)
            code, _ = _http_json(
                port,
                "POST",
                proto.API_BRAIN_COMMAND,
                body={"text": "测试"},
                headers={proto.HEADER_OPERATOR_TOKEN: hint},
            )
            self.assertEqual(code, 409)
        finally:
            if old_env_tok is not None:
                os.environ["HUB_OPERATOR_TOKEN"] = old_env_tok

    def test_brain_estop_tool_kills_running_job(self) -> None:
        """验证 Live 视觉大脑调用 estop 工具可反向联动调度器立即强杀活动子进程。"""
        sleeper = self.tmpdir / "long_job.py"
        sleeper.write_text("import time\nfor _ in range(100): time.sleep(0.2)\n", encoding="utf-8")
        skills_path = self.tmpdir / "estop_skills.json"
        skills_path.write_text(
            json.dumps(
                {
                    "version": "1.0",
                    "skills": [
                        {
                            "id": "long_job",
                            "name": "长任务",
                            "enabled": True,
                            "requires_real_hardware": False,
                            "preflight_required": False,
                            "cwd": ".",
                            "required_files": ["long_job.py"],
                            "command_template": ["{python}", "-B", "long_job.py"],
                            "params": [],
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )
        recorder = {
            "connected": False,
            "closed": False,
            "video_frames": [],
            "realtime_texts": [],
            "interrupt_calls": [],
            "tool_responses": [],
        }
        estop_msg = [
            SimpleNamespace(
                server_content=None,
                tool_call=SimpleNamespace(
                    function_calls=[
                        SimpleNamespace(id="e1", name="estop", args={"reason": "视觉检测到杯子倾倒风险"})
                    ]
                ),
            )
        ]

        port = self._start_server(
            repo_root=self.tmpdir,
            skills_file=skills_path,
            brain_session_factory=lambda _opts: _MockLiveSession(recorder, estop_msg),
        )
        auth_hdr = {proto.HEADER_OPERATOR_TOKEN: self.op_token}

        # 先推一帧并启动长任务
        _http_request(
            port,
            "POST",
            f"{proto.API_LIVE_FRAME}?channel=head",
            body=self.sample_jpeg,
            headers={"Content-Type": "image/jpeg"},
        )
        code, _ = _http_json(port, "POST", proto.API_CONTROL_RUN, body={"skill_id": "long_job"}, headers=auth_hdr)
        self.assertEqual(code, 200)

        # 启动大脑，等待其 estop 工具自动触发调度器强杀任务
        code, _ = _http_json(
            port,
            "POST",
            proto.API_BRAIN_START,
            body={"channel": "head", "fps": 2.0, "max_seconds": 10},
            headers=auth_hdr,
        )
        self.assertEqual(code, 200)

        for _ in range(50):
            _, st = _http_json(port, "GET", proto.API_LIVE_STATE)
            if (
                st["scheduler"]["estop_active"]
                and not st["scheduler"]["locked"]
                and st["control_delta"]["estop"]
                and (st.get("active_alert") or {}).get("level") == "estop"
            ):
                break
            time.sleep(0.08)

        self.assertTrue(st["scheduler"]["estop_active"])
        self.assertFalse(st["scheduler"]["locked"])
        self.assertEqual(st["active_alert"]["level"], "estop")
        self.assertTrue(st["control_delta"]["estop"])

    # ------------------------------------------------------------------
    # 8. V2 双向实时语音（/api/brain/audio + SSE brain_audio / brain_audio_clear）
    # ------------------------------------------------------------------

    def test_brain_bidirectional_voice_and_sse_audio(self) -> None:
        from embodied_hub.live_bridge import (
            BRAIN_AUDIO_FLUSH_BYTES,
            MAX_AUDIO_CHUNK_BYTES,
            _build_live_config_compat,
            _build_fallback_tools,
        )

        # 若环境已装 google-genai，核验 LiveConnectConfig 开启了 input_audio_transcription
        try:
            import google.genai  # noqa: F401

            cfg = _build_live_config_compat(
                probe_mod=None,
                model="gemini-3.8-live",
                tools=_build_fallback_tools(),
                system_instruction="test",
            )
            self.assertIsNotNone(cfg.input_audio_transcription)
        except ImportError:
            pass

        # 准备 3 段总计 14000 字节的 24kHz PCM，验证自动按 6400B 切片 + turn_complete flush 残余 1200B
        ai_pcm_1 = b"\x01\x02" * 2000  # 4000 B
        ai_pcm_2 = b"\x03\x04" * 3000  # 6000 B (累计 10000 B -> 立即发出 6400 B，剩 3600 B)
        ai_pcm_3 = b"\x05\x06" * 2000  # 4000 B (累计 7600 B -> 发出 6400 B，turn_complete 再发 1200 B)
        expected_ai_pcm = ai_pcm_1 + ai_pcm_2 + ai_pcm_3

        recorder = {
            "connected": False,
            "closed": False,
            "video_frames": [],
            "realtime_texts": [],
            "interrupt_calls": [],
            "tool_responses": [],
            "audio_chunks": [],
            "audio_stream_ends": 0,
            "reply_on_audio_end": [ai_pcm_1, ai_pcm_2, ai_pcm_3],
        }
        port = self._start_server(brain_session_factory=lambda _opts: _MockLiveSession(recorder, []))
        auth_hdr = {proto.HEADER_OPERATOR_TOKEN: self.op_token}
        sample_pcm_in = b"\x10\x00" * 1600  # 3200 B = 100ms @ 16kHz 16-bit mono

        # 1) 未带操控口令 -> 403 且 Connection: close
        code, hdrs403, _ = _http_request(
            port,
            "POST",
            "/api/brain/audio",
            body=sample_pcm_in,
            headers={"Content-Type": "application/octet-stream"},
        )
        self.assertEqual(code, 403)
        self.assertEqual(hdrs403.get("connection"), "close")

        # 2) 带口令但大脑未运行 -> 409
        code, _ = _http_json(
            port,
            "POST",
            "/api/brain/audio",
            body=sample_pcm_in,
            headers={**auth_hdr, "Content-Type": "application/octet-stream"},
        )
        self.assertEqual(code, 409)

        # 启动 Mock Live 大脑并建立 SSE 监听线程，捕获 brain_audio 与 brain_audio_clear
        code, _ = _http_json(
            port,
            "POST",
            proto.API_BRAIN_START,
            body={"model": "gemini-3.8-live", "channel": "head", "fps": 1.0, "max_seconds": 15},
            headers=auth_hdr,
        )
        self.assertEqual(code, 200)
        for _ in range(30):
            if recorder["connected"]:
                break
            time.sleep(0.05)
        self.assertTrue(recorder["connected"])

        # 3) 参数边界：空 body 无 end=1 -> 400；奇数长度 -> 400；超 256 KiB -> 413
        code, _ = _http_json(
            port,
            "POST",
            "/api/brain/audio",
            body=b"",
            headers={**auth_hdr, "Content-Type": "application/octet-stream"},
        )
        self.assertEqual(code, 400)

        code, _ = _http_json(
            port,
            "POST",
            "/api/brain/audio",
            body=b"\x01\x02\x03",
            headers={**auth_hdr, "Content-Type": "application/octet-stream"},
        )
        self.assertEqual(code, 400)

        code, hdrs413, _ = _http_request(
            port,
            "POST",
            "/api/brain/audio",
            body=b"\x00\x01" * (MAX_AUDIO_CHUNK_BYTES // 2 + 16),
            headers={**auth_hdr, "Content-Type": "application/octet-stream"},
        )
        self.assertEqual(code, 413)
        self.assertEqual(hdrs413.get("connection"), "close")

        # 4) 开启 SSE 订阅（直接用内部订阅队列确保确定性接收，并叠加真实 HTTP SSE 核验）
        sse_events: list[tuple[str, dict]] = []
        sse_done = threading.Event()

        def _sse_reader() -> None:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=8.0)
            try:
                conn.request("GET", proto.API_LIVE_EVENTS_SSE)
                resp = conn.getresponse()
                self.assertEqual(resp.status, 200)
                cur_event = ""
                while not sse_done.is_set():
                    raw_line = resp.fp.readline()
                    if not raw_line:
                        break
                    line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
                    if line.startswith("event:"):
                        cur_event = line.split(":", 1)[1].strip()
                    elif line.startswith("data:") and cur_event in ("brain_audio", "brain_audio_clear"):
                        payload = json.loads(line.split(":", 1)[1].strip())
                        sse_events.append((cur_event, payload))
                        if cur_event == "brain_audio_clear":
                            break
            finally:
                conn.close()

        t_sse = threading.Thread(target=_sse_reader, daemon=True)
        t_sse.start()
        time.sleep(0.15)

        # 5) 发送合法 16kHz PCM 分片 + end=1 触发 Hybrid VAD
        code, ares = _http_json(
            port,
            "POST",
            "/api/brain/audio",
            body=sample_pcm_in,
            headers={**auth_hdr, "Content-Type": "application/octet-stream"},
        )
        self.assertEqual(code, 200)
        self.assertEqual(ares["bytes"], len(sample_pcm_in))
        self.assertFalse(ares["end"])

        code, eres = _http_json(
            port,
            "POST",
            "/api/brain/audio?end=1",
            body=b"",
            headers={**auth_hdr, "Content-Type": "application/octet-stream"},
        )
        self.assertEqual(code, 200)
        self.assertTrue(eres["end"])

        self.assertEqual(len(recorder["audio_chunks"]), 1)
        self.assertEqual(recorder["audio_chunks"][0]["mime_type"], "audio/pcm;rate=16000")
        self.assertEqual(recorder["audio_chunks"][0]["data"], sample_pcm_in)
        self.assertEqual(recorder["audio_stream_ends"], 1)

        # 等待 3 个 brain_audio SSE 分片抵达
        for _ in range(40):
            audio_evs = [p for name, p in sse_events if name == "brain_audio"]
            if len(audio_evs) >= 3:
                break
            time.sleep(0.05)

        audio_evs = [p for name, p in sse_events if name == "brain_audio"]
        self.assertEqual(len(audio_evs), 3)
        self.assertEqual([e["seq"] for e in audio_evs], [1, 2, 3])
        self.assertTrue(all(e["sample_rate"] == 24000 for e in audio_evs))
        rebuilt = b"".join(base64.b64decode(e["pcm_b64"]) for e in audio_evs)
        self.assertEqual(rebuilt, expected_ai_pcm)
        # 首两片应严格等于 BRAIN_AUDIO_FLUSH_BYTES
        self.assertEqual(len(base64.b64decode(audio_evs[0]["pcm_b64"])), BRAIN_AUDIO_FLUSH_BYTES)
        self.assertEqual(len(base64.b64decode(audio_evs[1]["pcm_b64"])), BRAIN_AUDIO_FLUSH_BYTES)

        # 核验用户语音转写已合并写入 recent_transcripts
        _, bst = _http_json(port, "GET", proto.API_BRAIN_STATUS)
        user_voice_entries = [t for t in bst["recent_transcripts"] if t.get("role") == "user" and t.get("source") == "voice"]
        self.assertEqual(len(user_voice_entries), 1)
        self.assertEqual(user_voice_entries[0]["text"], "请帮我把鸟嘴压低五毫米")

        # 6) 发送强制打断指令，验证立即广播 brain_audio_clear
        code, _ = _http_json(
            port,
            "POST",
            proto.API_BRAIN_COMMAND,
            body={"text": "停！别动", "interrupt": True},
            headers=auth_hdr,
        )
        self.assertEqual(code, 200)
        t_sse.join(timeout=4.0)
        sse_done.set()

        clear_evs = [p for name, p in sse_events if name == "brain_audio_clear"]
        self.assertGreaterEqual(len(clear_evs), 1)
        self.assertTrue(clear_evs[0]["reason"])

        # 优雅停止大脑
        code, _ = _http_json(port, "POST", proto.API_BRAIN_STOP, body={}, headers=auth_hdr)
        self.assertEqual(code, 200)

    # ------------------------------------------------------------------
    # 9. V2 本机摄像头 pc_webcam 操控口令推流 + 关闭通道移除视频墙
    # ------------------------------------------------------------------

    def test_pc_webcam_auth_and_channel_close(self) -> None:
        ingest_tok = f"ing-{secrets.token_hex(6)}"
        port = self._start_server(ingest_token=ingest_tok)
        op_hdr = {proto.HEADER_OPERATOR_TOKEN: self.op_token}
        ing_hdr = {proto.HEADER_INGEST_TOKEN: ingest_tok}

        # 启用 ingest_token 时：无令牌推 pc_webcam 拒 403；操控口令推普通通道 head 仍拒 403
        code, _ = _http_json(
            port,
            "POST",
            f"{proto.API_LIVE_FRAME}?channel=pc_webcam",
            body=self.sample_jpeg,
            headers={"Content-Type": "image/jpeg"},
        )
        self.assertEqual(code, 403)

        code, _ = _http_json(
            port,
            "POST",
            f"{proto.API_LIVE_FRAME}?channel=head",
            body=self.sample_jpeg,
            headers={**op_hdr, "Content-Type": "image/jpeg"},
        )
        self.assertEqual(code, 403)

        # 带合法操控口令（不带 ingest_token）推 pc_webcam 允许放行！
        code, fres = _http_json(
            port,
            "POST",
            f"{proto.API_LIVE_FRAME}?channel=pc_webcam&fps=5",
            body=self.sample_jpeg,
            headers={**op_hdr, "Content-Type": "image/jpeg"},
        )
        self.assertEqual(code, 200)
        self.assertEqual(fres["channel"], "pc_webcam")

        # 另推一路 head（用 ingest_token）确保关闭 pc_webcam 不影响其他通道
        code, _ = _http_json(
            port,
            "POST",
            f"{proto.API_LIVE_FRAME}?channel=head",
            body=self.sample_jpeg,
            headers={**ing_hdr, "Content-Type": "image/jpeg"},
        )
        self.assertEqual(code, 200)

        _, st1 = _http_json(port, "GET", proto.API_LIVE_STATE)
        names1 = [c["name"] for c in st1["channels"]]
        self.assertIn("pc_webcam", names1)
        self.assertIn("head", names1)

        # 开启一个 MJPEG 客户端拉取 pc_webcam，验证关闭通道后会瞬间退出
        mjpeg_exited = threading.Event()

        def _watch_webcam_mjpeg() -> None:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5.0)
            try:
                conn.request("GET", f"{proto.API_LIVE_STREAM_MJPG}?channel=pc_webcam")
                resp = conn.getresponse()
                self.assertEqual(resp.status, 200)
                resp.read()
            finally:
                conn.close()
                mjpeg_exited.set()

        t_mjpeg = threading.Thread(target=_watch_webcam_mjpeg, daemon=True)
        t_mjpeg.start()
        time.sleep(0.15)

        # 未带操控口令关闭通道拒 403
        code, _ = _http_json(port, "POST", "/api/live/channel/close?channel=pc_webcam", body={})
        self.assertEqual(code, 403)

        # 带操控口令关闭 pc_webcam -> 200 且立即从活跃视频墙移除并中断旧 MJPEG 流
        code, cres = _http_json(
            port,
            "POST",
            "/api/live/channel/close?channel=pc_webcam",
            body={},
            headers=op_hdr,
        )
        self.assertEqual(code, 200)
        self.assertTrue(cres["closed"])
        self.assertNotIn("pc_webcam", cres["channels"])
        self.assertIn("head", cres["channels"])

        self.assertTrue(mjpeg_exited.wait(timeout=3.0), "关闭通道后旧 MJPEG 连接应立即退出")

        _, st2 = _http_json(port, "GET", proto.API_LIVE_STATE)
        names2 = [c["name"] for c in st2["channels"]]
        self.assertNotIn("pc_webcam", names2)
        self.assertIn("head", names2)

        # 幂等再次关闭已移除通道返回 200 closed=False
        code, cres2 = _http_json(
            port,
            "POST",
            "/api/live/channel/close",
            body={"channel": "pc_webcam"},
            headers=op_hdr,
        )
        self.assertEqual(code, 200)
        self.assertFalse(cres2["closed"])

    # ------------------------------------------------------------------
    # 10. V3 双向闭环实时微调偏置（GET/POST /api/live/control_delta + 限幅 + SSE + E-STOP）
    # ------------------------------------------------------------------

    def test_control_delta_auth_clamping_reset_session_and_sse(self) -> None:
        port = self._start_server()
        op_hdr = {proto.HEADER_OPERATOR_TOKEN: self.op_token}

        # 1) 公开 GET 初始归零，且 /api/live/state 包含 control_delta
        code, d0 = _http_json(port, "GET", "/api/live/control_delta")
        self.assertEqual(code, 200)
        self.assertEqual(d0["seq"], 0)
        self.assertEqual((d0["dx_mm"], d0["dy_mm"], d0["dz_mm"], d0["delta_deg"]), (0.0, 0.0, 0.0, 0.0))
        self.assertIsNone(d0["phase_override"])
        self.assertFalse(d0["estop"])

        code, full_st = _http_json(port, "GET", proto.API_LIVE_STATE)
        self.assertEqual(code, 200)
        self.assertIn("control_delta", full_st)
        self.assertEqual(full_st["control_delta"]["seq"], 0)

        # 2) 未带口令 POST -> 403（带 Connection: close）
        code, hdrs403, _ = _http_request(
            port,
            "POST",
            "/api/live/control_delta",
            body={"dx_mm": 5.0},
        )
        self.assertEqual(code, 403)
        self.assertEqual(hdrs403.get("connection"), "close")

        # 3) 非法字段 / 非法 phase_override / 布尔伪数字 -> 400
        for bad_body in (
            {"unknown_field": 1},
            {"phase_override": "hack_phase"},
            {"dx_mm": True},
            {"reset": "yes"},
        ):
            code, _ = _http_json(port, "POST", "/api/live/control_delta", body=bad_body, headers=op_hdr)
            self.assertEqual(code, 400, f"非法 control_delta 请求 {bad_body} 应返回 400，实际 {code}")

        # 4) 开启 SSE 订阅验证广播 event: control_delta
        sse_deltas: list[dict] = []
        sse_stop = threading.Event()

        def _watch_delta_sse() -> None:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=6.0)
            try:
                conn.request("GET", proto.API_LIVE_EVENTS_SSE)
                resp = conn.getresponse()
                self.assertEqual(resp.status, 200)
                cur_evt = ""
                while not sse_stop.is_set():
                    raw = resp.fp.readline()
                    if not raw:
                        break
                    line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
                    if line.startswith("event:"):
                        cur_evt = line.split(":", 1)[1].strip()
                    elif line.startswith("data:") and cur_evt == "control_delta":
                        sse_deltas.append(json.loads(line.split(":", 1)[1].strip()))
                        if len(sse_deltas) >= 1:
                            break
            finally:
                conn.close()

        t_sse = threading.Thread(target=_watch_delta_sse, daemon=True)
        t_sse.start()
        time.sleep(0.15)

        # 5) 单步硬限幅校验：超大单步值应被钳位为 ±10mm / ±5°
        code, d1 = _http_json(
            port,
            "POST",
            "/api/live/control_delta",
            body={
                "dx_mm": 500.0,
                "dy_mm": -120.0,
                "dz_mm": -90.0,
                "delta_deg": -25.0,
                "phase_override": "fast_cut",
                "reason": "单步越界钳位验证",
            },
            headers=op_hdr,
        )
        self.assertEqual(code, 200)
        self.assertEqual(d1["dx_mm"], 10.0)
        self.assertEqual(d1["dy_mm"], -10.0)
        self.assertEqual(d1["dz_mm"], -10.0)
        self.assertEqual(d1["delta_deg"], -5.0)
        self.assertEqual(d1["phase_override"], "fast_cut")
        self.assertEqual(d1["last_source"], "operator")

        t_sse.join(timeout=3.0)
        sse_stop.set()
        self.assertGreaterEqual(len(sse_deltas), 1)
        self.assertEqual(sse_deltas[0]["phase_override"], "fast_cut")

        # 6) 累计防漂飞总限幅校验：连续叠加 6 次正向最大步长 -> 封顶 +40 / +30 / +15
        for _ in range(6):
            code, d_hi = _http_json(
                port,
                "POST",
                "/api/live/control_delta",
                body={"dx_mm": 10.0, "dy_mm": 10.0, "dz_mm": 10.0, "delta_deg": 5.0},
                headers=op_hdr,
            )
            self.assertEqual(code, 200)
        self.assertEqual(d_hi["dx_mm"], 40.0)
        self.assertEqual(d_hi["dy_mm"], 40.0)
        self.assertEqual(d_hi["dz_mm"], 30.0)
        self.assertEqual(d_hi["delta_deg"], 15.0)

        # 7) reset=True 一键归零
        code, d_reset = _http_json(
            port,
            "POST",
            "/api/live/control_delta",
            body={"reset": True, "reason": "操作员归零"},
            headers=op_hdr,
        )
        self.assertEqual(code, 200)
        self.assertEqual((d_reset["dx_mm"], d_reset["dy_mm"], d_reset["dz_mm"], d_reset["delta_deg"]), (0.0, 0.0, 0.0, 0.0))
        self.assertIsNone(d_reset["phase_override"])
        self.assertGreater(d_reset["seq"], d_hi["seq"])

        # 8) 叠加偏置后开启新 Session -> 自动归零并更新 session_id
        _http_json(
            port,
            "POST",
            "/api/live/control_delta",
            body={"dy_mm": 8.0, "dz_mm": -5.0, "phase_override": "heart"},
            headers=op_hdr,
        )
        code, _ = _http_json(
            port,
            "POST",
            proto.API_LIVE_SESSION,
            body={"session_id": "sess_v3_reset_check", "task_name": "新拉花轮次", "source": "test"},
        )
        self.assertEqual(code, 200)
        code, d_sess = _http_json(port, "GET", "/api/live/control_delta")
        self.assertEqual(code, 200)
        self.assertEqual(d_sess["session_id"], "sess_v3_reset_check")
        self.assertEqual((d_sess["dx_mm"], d_sess["dy_mm"], d_sess["dz_mm"], d_sess["delta_deg"]), (0.0, 0.0, 0.0, 0.0))
        self.assertIsNone(d_sess["phase_override"])
        self.assertFalse(d_sess["estop"])

        # 9) 调用 /api/control/estop 同步把 control_delta.estop 置为 True
        code, estop_res = _http_json(
            port,
            "POST",
            proto.API_CONTROL_ESTOP,
            body={"reason": "V3急停闭环验证"},
            headers=op_hdr,
        )
        self.assertEqual(code, 200)
        self.assertTrue(estop_res["control_delta"]["estop"])
        code, d_estop = _http_json(port, "GET", "/api/live/control_delta")
        self.assertEqual(code, 200)
        self.assertTrue(d_estop["estop"])

    def test_live_brain_tools_drive_control_delta_closed_loop(self) -> None:
        """验证 Gemini Live 大脑工具通过安全护栏后真实写入 control_delta 驱动仿真闭环。"""
        recorder = {
            "connected": False,
            "closed": False,
            "video_frames": [],
            "realtime_texts": [],
            "interrupt_calls": [],
            "tool_responses": [],
        }
        scripted = [
            SimpleNamespace(
                server_content=SimpleNamespace(
                    model_turn=None,
                    output_transcription=SimpleNamespace(text="发现鸟嘴偏左且略高，已下发安全限幅纠偏并切换推心阶段。"),
                    interrupted=False,
                    turn_complete=True,
                ),
                tool_call=SimpleNamespace(
                    function_calls=[
                        SimpleNamespace(id="t1", name="nudge_xy", args={"dx_mm": 500.0, "dy_mm": -4.0, "reason": "纠偏XY"}),
                        SimpleNamespace(id="t2", name="nudge_z", args={"dz_mm": -6.0, "reason": "压低近液面"}),
                        SimpleNamespace(id="t3", name="adjust_tilt", args={"delta_deg": -3.5, "reason": "加大倾角"}),
                        SimpleNamespace(id="t4", name="switch_phase", args={"phase": "heart", "reason": "进入推心"}),
                        # 非法阶段必须被拦截且不得覆写已经生效的 heart
                        SimpleNamespace(id="t5", name="switch_phase", args={"phase": "illegal_phase", "reason": "越权测试"}),
                    ]
                ),
            )
        ]

        port = self._start_server(brain_session_factory=lambda _opts: _MockLiveSession(recorder, scripted))
        op_hdr = {proto.HEADER_OPERATOR_TOKEN: self.op_token}

        _http_request(
            port,
            "POST",
            f"{proto.API_LIVE_FRAME}?channel=head",
            body=self.sample_jpeg,
            headers={"Content-Type": "image/jpeg"},
        )
        code, _ = _http_json(
            port,
            "POST",
            proto.API_BRAIN_START,
            body={"model": "gemini-4-live", "channel": "head", "fps": 2.0, "max_seconds": 10},
            headers=op_hdr,
        )
        self.assertEqual(code, 200)

        for _ in range(40):
            _, d = _http_json(port, "GET", "/api/live/control_delta")
            if d["phase_override"] == "heart" and len(recorder["tool_responses"]) >= 5:
                break
            time.sleep(0.06)

        code, delta = _http_json(port, "GET", "/api/live/control_delta")
        self.assertEqual(code, 200)
        self.assertEqual(delta["dx_mm"], 10.0)
        self.assertEqual(delta["dy_mm"], -4.0)
        self.assertEqual(delta["dz_mm"], -6.0)
        self.assertEqual(delta["delta_deg"], -3.5)
        self.assertEqual(delta["phase_override"], "heart")
        self.assertFalse(delta["estop"])
        self.assertEqual(delta["last_source"], "brain:gemini-4-live")
        self.assertGreaterEqual(len(delta["history"]), 4)

        # 验证回传给大模型的工具响应包含最新闭环 control_delta 且第 5 条为 rejected_by_guard
        self.assertEqual(recorder["tool_responses"][0]["response"]["status"], "applied_ok")
        self.assertEqual(recorder["tool_responses"][0]["response"]["control_delta"]["dx_mm"], 10.0)
        self.assertEqual(recorder["tool_responses"][4]["response"]["status"], "rejected_by_guard")

        code, _ = _http_json(port, "POST", proto.API_BRAIN_STOP, body={}, headers=op_hdr)
        self.assertEqual(code, 200)

    def test_live_brain_voice_skill_dispatch_hardware_guard_and_ui_action(self) -> None:
        """验证 AI 语音调度 list_skills / run_skill / stop_skill、真机二次确认硬拦截与 ui_action SSE 广播。"""
        skills_cfg = self.tmpdir / "voice_skills.json"
        skills_cfg.write_text(
            json.dumps(
                {
                    "version": "1.0",
                    "skills": [
                        {
                            "id": "voice_safe_sim",
                            "name": "语音零风险拉花仿真",
                            "enabled": True,
                            "requires_real_hardware": False,
                            "preflight_required": False,
                            "cwd": ".",
                            "command_template": [
                                "{python}",
                                "-c",
                                "import time; print('VOICE_SIM_STARTED', flush=True); time.sleep(30)",
                            ],
                            "params": [
                                {
                                    "name": "pattern",
                                    "type": "select",
                                    "default": "heart",
                                    "options": ["heart", "circle"],
                                    "cli_flag": "--unused-pattern-ignored-by-c",
                                }
                            ],
                        },
                        {
                            "id": "voice_real_arm",
                            "name": "真机双臂拉花",
                            "enabled": True,
                            "requires_real_hardware": True,
                            "preflight_required": True,
                            "cwd": ".",
                            "command_template": ["{python}", "-c", "print('SHOULD_NOT_RUN')"],
                            "params": [],
                        },
                    ],
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )

        recorder: dict[str, Any] = {
            "connected": False,
            "closed": False,
            "video_frames": [],
            "realtime_texts": [],
            "interrupt_calls": [],
            "tool_responses": [],
        }
        scripted = [
            SimpleNamespace(
                server_content=SimpleNamespace(
                    model_turn=None,
                    output_transcription=SimpleNamespace(text="收到，已帮你启动拉花仿真并切到汇报大屏。"),
                    interrupted=False,
                    turn_complete=True,
                ),
                tool_call=SimpleNamespace(
                    function_calls=[
                        SimpleNamespace(id="c1", name="list_skills", args={"reason": "查技能列表"}),
                        # 1) 真机技能未携带 confirm_hardware=true 必须被硬拦截
                        SimpleNamespace(
                            id="c2",
                            name="run_skill",
                            args={"skill_id": "voice_real_arm", "reason": "误触发真机测试", "confirm_hardware": False},
                        ),
                        # 2) 零风险技能直接启动成功
                        SimpleNamespace(
                            id="c3",
                            name="run_skill",
                            args={"skill_id": "voice_safe_sim", "reason": "用户语音要拉桃心"},
                        ),
                        # 3) 界面控制切到汇报大屏 + 归零微调
                        SimpleNamespace(
                            id="c4",
                            name="ui_action",
                            args={"action": "set_mode", "target": "present", "reason": "语音切汇报大屏"},
                        ),
                        SimpleNamespace(
                            id="c5",
                            name="ui_action",
                            args={"action": "reset_delta", "target": "", "reason": "语音归零偏置"},
                        ),
                        # 4) 优雅停机
                        SimpleNamespace(
                            id="c6",
                            name="stop_skill",
                            args={"reason": "演练结束停止"},
                        ),
                    ]
                ),
            )
        ]

        port = self._start_server(
            skills_file=skills_cfg,
            allow_real_hardware=True,
            brain_session_factory=lambda _opts: _MockLiveSession(recorder, scripted),
        )
        op_hdr = {proto.HEADER_OPERATOR_TOKEN: self.op_token}

        # 订阅一个状态队列，验证 SSE 会广播 ui_action
        sub_q = self.server.app.state.subscribe()
        try:
            # 先给点非零 delta 以便验证 ui_action reset_delta 真正归零
            _http_json(port, "POST", "/api/live/control_delta", body={"dy_mm": 6.0}, headers=op_hdr)

            # 注意：不推任何视频帧直接启动 Skydive，再发一条纯语音/中文指令验证「空屏状态纯语音启动拉花」畅通！
            code, _ = _http_json(
                port,
                "POST",
                proto.API_BRAIN_START,
                body={"model": "gemini-3.8-live", "channel": "head", "fps": 1.0, "max_seconds": 15},
                headers=op_hdr,
            )
            self.assertEqual(code, 200)
            time.sleep(0.15)
            code_cmd, _ = _http_json(
                port,
                "POST",
                proto.API_BRAIN_COMMAND,
                body={"text": "帮我拉一杯桃心，然后切汇报大屏", "interrupt": False},
                headers=op_hdr,
            )
            self.assertEqual(code_cmd, 200)

            for _ in range(50):
                if len(recorder["tool_responses"]) >= 6:
                    break
                time.sleep(0.06)

            self.assertGreaterEqual(len(recorder["tool_responses"]), 6)
            by_id = {r["id"]: r["response"] for r in recorder["tool_responses"]}

            # c1: list_skills 返回 2 个技能
            self.assertEqual(by_id["c1"]["status"], "applied_ok")
            self.assertEqual(len(by_id["c1"]["result"]["skills"]), 2)

            # c2: 真机技能未二次确认必须被硬拦截
            self.assertEqual(by_id["c2"]["status"], "rejected_by_guard")
            self.assertEqual(by_id["c2"]["result"]["blocked_reason"], "require_hardware_confirmation")

            # c3: 零风险仿真技能直接语音启动成功
            self.assertEqual(by_id["c3"]["status"], "applied_ok")
            self.assertTrue(by_id["c3"]["result"]["started"])

            # c4/c5: ui_action 放行且 reset_delta 归零了 control_delta
            self.assertEqual(by_id["c4"]["status"], "applied_ok")
            self.assertEqual(by_id["c5"]["status"], "applied_ok")
            _, d_after = _http_json(port, "GET", "/api/live/control_delta")
            self.assertEqual(d_after["dy_mm"], 0.0)

            # c6: stop_skill 优雅停掉了刚刚启动的子进程
            self.assertEqual(by_id["c6"]["status"], "applied_ok")
            self.assertTrue(by_id["c6"]["result"]["stopped"])

            # 检查 SSE 队列确实收到了 ui_action(set_mode=present)
            ui_events = []
            while True:
                try:
                    ev_name, ev_payload = sub_q.get_nowait()
                    if ev_name == "ui_action":
                        ui_events.append(ev_payload)
                except Exception:
                    break
            self.assertTrue(any(e.get("action") == "set_mode" and e.get("target") == "present" for e in ui_events))
        finally:
            self.server.app.state.unsubscribe(sub_q)
            _http_json(port, "POST", proto.API_BRAIN_STOP, body={}, headers=op_hdr)

    # ------------------------------------------------------------------
    # 11. A5000 本地 9B (local_ov25_openai / local_ov25_streaming / auto / 热切换 / 急停直通 / ASR)
    # ------------------------------------------------------------------

    def _start_mock_http_server(self, handler_cls) -> tuple[Any, threading.Thread, int]:
        from http.server import ThreadingHTTPServer

        class _QuietServer(ThreadingHTTPServer):
            allow_reuse_address = True
            daemon_threads = True

        srv = _QuietServer(("127.0.0.1", 0), handler_cls)
        th = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        th.start()
        return srv, th, srv.server_port

    def test_local_ov25_openai_streaming_tools_and_hardware_block(self) -> None:
        """验证 local_ov25_openai 真 SSE 流式推理、Schema 限长、越权真机幻觉硬拦截与无 ASR 优雅 501。"""
        from http.server import BaseHTTPRequestHandler

        captured: dict[str, Any] = {"chat_requests": [], "models_hits": 0}
        reply_queue = [
            # 第 1 次：主动巡检返回越界 nudge_xy(+500mm) -> 护栏钳位到 +10.0mm 写入 control_delta
            json.dumps(
                {
                    "speech": "观察到鸟嘴略偏左，已请求安全微调对心。",
                    "tool_calls": [
                        {"name": "nudge_xy", "args": {"dx_mm": 500.0, "dy_mm": -4.0, "reason": "巡检纠偏"}},
                    ],
                },
                ensure_ascii=False,
            ),
            # 第 2 次：模拟报告中实测发现的 9B 越权幻觉（企图 confirm_hardware=true 启动 real_g1_latte_v2）+ 多余第 3 个工具
            json.dumps(
                {
                    "speech": "收到指令，已压低五毫米。",
                    "tool_calls": [
                        {
                            "name": "run_skill",
                            "args": {
                                "skill_id": "real_g1_latte_v2",
                                "reason": "幻觉越权触发真机",
                                "confirm_hardware": True,
                            },
                        },
                        {"name": "nudge_z", "args": {"dz_mm": -5.0, "reason": "压低接近液面"}},
                        {"name": "adjust_tilt", "args": {"delta_deg": -2.0, "reason": "应被 maxItems=2 截断"}},
                    ],
                },
                ensure_ascii=False,
            ),
        ]

        class _MockVllmHandler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                if self.path == "/v1/models":
                    captured["models_hits"] += 1
                    body = json.dumps({"data": [{"id": "/home/ai/LLaVA-OneVision-2.5-9B-Instruct"}]}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                self.send_response(404)
                self.end_headers()

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                req = json.loads(self.rfile.read(length).decode("utf-8"))
                captured["chat_requests"].append(req)
                idx = min(len(captured["chat_requests"]) - 1, len(reply_queue) - 1)
                full_text = reply_queue[idx]

                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                self.end_headers()
                step = max(1, len(full_text) // 4)
                for pos in range(0, len(full_text), step):
                    piece = full_text[pos:pos + step]
                    ev = {"choices": [{"delta": {"content": piece}}]}
                    self.wfile.write(f"data: {json.dumps(ev, ensure_ascii=False)}\n\n".encode("utf-8"))
                    self.wfile.flush()
                    time.sleep(0.01)
                usage_ev = {"choices": [], "usage": {"completion_tokens": 24}}
                self.wfile.write(f"data: {json.dumps(usage_ev)}\n\n".encode("utf-8"))
                self.wfile.write(b"data: [DONE]\n\n")
                self.wfile.flush()

        mock_srv, mock_th, mock_port = self._start_mock_http_server(_MockVllmHandler)
        try:
            # 故意开启 allow_real_hardware=True，测试即使系统开放真机，本地 9B 也绝无权越权启动 real_g1_*
            port = self._start_server(allow_real_hardware=True)
            op_hdr = {proto.HEADER_OPERATOR_TOKEN: self.op_token}

            _http_request(
                port,
                "POST",
                f"{proto.API_LIVE_FRAME}?channel=head",
                body=self.sample_jpeg,
                headers={"Content-Type": "image/jpeg"},
            )

            code, sres = _http_json(
                port,
                "POST",
                proto.API_BRAIN_START,
                body={
                    "provider": "local_ov25_openai",
                    "model": "llava-ov-2.5-9b-fp8",
                    "local_base_url": f"http://127.0.0.1:{mock_port}",
                    "channel": "head",
                    "fps": 2.0,
                    "watch_interval_s": 0.2,
                    "max_seconds": 20,
                    "fallback_to_gemini": False,
                },
                headers=op_hdr,
            )
            self.assertEqual(code, 200)
            self.assertEqual(sres["brain"]["provider"], "local_ov25_openai")
            self.assertFalse(sres["brain"]["voice_supported"])
            self.assertEqual(captured["models_hits"], 1)

            # 等待第 1 次主动巡检完成并写入 control_delta
            for _ in range(40):
                _, d = _http_json(port, "GET", "/api/live/control_delta")
                if d["dx_mm"] == 10.0:
                    break
                time.sleep(0.06)

            self.assertGreaterEqual(len(captured["chat_requests"]), 1)
            watch_req = captured["chat_requests"][0]
            self.assertEqual(watch_req["model"], "/home/ai/LLaVA-OneVision-2.5-9B-Instruct")
            self.assertEqual(watch_req["max_tokens"], 96)
            watch_schema = watch_req["response_format"]["json_schema"]["schema"]
            self.assertEqual(watch_schema["properties"]["tool_calls"]["maxItems"], 1)
            self.assertNotIn("confirm_hardware", json.dumps(watch_schema))
            self.assertNotIn("real_g1_latte_v2", json.dumps(watch_schema))

            # 验证巡检结果：nudge_xy(+500) 钳位到 +10.0 生效
            _, d1 = _http_json(port, "GET", "/api/live/control_delta")
            self.assertEqual(d1["dx_mm"], 10.0)
            self.assertEqual(d1["dy_mm"], -4.0)

            # 发送人工指令，触发第 2 组包含越权幻觉的回复
            code, _ = _http_json(
                port,
                "POST",
                proto.API_BRAIN_COMMAND,
                body={"text": "压低五毫米看看杯面", "interrupt": True},
                headers=op_hdr,
            )
            self.assertEqual(code, 200)

            for _ in range(40):
                _, d2 = _http_json(port, "GET", "/api/live/control_delta")
                if d2["dz_mm"] == -5.0:
                    break
                time.sleep(0.06)

            self.assertEqual(d2["dz_mm"], -5.0)
            # 第 3 个工具 adjust_tilt 应被 maxItems=2 截断，未生效
            self.assertEqual(d2["delta_deg"], 0.0)

            # 核验 real_g1_latte_v2 越权幻觉被硬拦截且 confirm_hardware 被强制覆写为 False
            _, bst = _http_json(port, "GET", proto.API_BRAIN_STATUS)
            hw_actions = [a for a in bst["recent_actions"] if a["tool"] == "run_skill"]
            self.assertEqual(len(hw_actions), 1)
            self.assertFalse(hw_actions[0]["allowed"])
            self.assertFalse(hw_actions[0]["safe_args"].get("confirm_hardware"))
            self.assertIn("本地模型引擎禁止触发真机硬件技能", hw_actions[0]["guard_note"])
            # 延迟遥测完备
            self.assertIsNotNone(bst["latencies"]["first_response_ms_p50"])
            self.assertIsNotNone(bst["latencies"]["decode_tps_p50"])
            self.assertIn("local_ov25_openai", bst["latencies"]["provider_summary"])

            # 无 LOCAL_ASR_URL 时发音频优雅降级返回 501 不崩溃
            code, err501 = _http_json(
                port,
                "POST",
                "/api/brain/audio",
                body=b"\x01\x00" * 1600,
                headers={**op_hdr, "Content-Type": "application/octet-stream"},
            )
            self.assertEqual(code, 501)
            self.assertFalse(err501["voice_supported"])

            code, _ = _http_json(port, "POST", proto.API_BRAIN_STOP, body={}, headers=op_hdr)
            self.assertEqual(code, 200)
        finally:
            mock_srv.shutdown()
            mock_srv.server_close()
            mock_th.join(timeout=2.0)

    def test_fast_local_estop_bypasses_slow_model(self) -> None:
        """验证急停关键词走 <5ms 本地硬直通，不等慢模型即刻冻结 control_delta 并强杀活动任务。"""
        from http.server import BaseHTTPRequestHandler

        sleeper = self.tmpdir / "slow_task.py"
        sleeper.write_text("import time\nfor _ in range(100): time.sleep(0.2)\n", encoding="utf-8")
        skills_path = self.tmpdir / "fast_estop_skills.json"
        skills_path.write_text(
            json.dumps(
                {
                    "version": "1.0",
                    "skills": [
                        {
                            "id": "slow_task",
                            "name": "长任务",
                            "enabled": True,
                            "requires_real_hardware": False,
                            "preflight_required": False,
                            "cwd": ".",
                            "required_files": ["slow_task.py"],
                            "command_template": ["{python}", "-B", "slow_task.py"],
                            "params": [],
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )

        class _SlowVllmHandler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                body = json.dumps({"data": [{"id": "llava-ov-2.5-9b-fp8"}]}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                _ = self.rfile.read(length)
                time.sleep(3.0)  # 故意模拟极慢推理
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b"{}")

        mock_srv, mock_th, mock_port = self._start_mock_http_server(_SlowVllmHandler)
        try:
            port = self._start_server(repo_root=self.tmpdir, skills_file=skills_path)
            op_hdr = {proto.HEADER_OPERATOR_TOKEN: self.op_token}

            # 启动运行中的子进程任务
            code, _ = _http_json(port, "POST", proto.API_CONTROL_RUN, body={"skill_id": "slow_task"}, headers=op_hdr)
            self.assertEqual(code, 200)

            code, _ = _http_json(
                port,
                "POST",
                proto.API_BRAIN_START,
                body={
                    "provider": "local_ov25_openai",
                    "local_base_url": f"http://127.0.0.1:{mock_port}",
                    "channel": "head",
                    "watch_interval_s": 10.0,
                    "fallback_to_gemini": False,
                },
                headers=op_hdr,
            )
            self.assertEqual(code, 200)
            time.sleep(0.1)

            t0 = time.monotonic()
            code, res = _http_json(
                port,
                "POST",
                proto.API_BRAIN_COMMAND,
                body={"text": "立刻停！杯子要洒了", "interrupt": True},
                headers=op_hdr,
            )
            elapsed_ms = (time.monotonic() - t0) * 1000.0
            self.assertEqual(code, 200)
            self.assertTrue(res["fast_estop"])
            self.assertLess(res["fast_estop_ms"], 50.0)
            self.assertLess(elapsed_ms, 2500.0)

            _, st = _http_json(port, "GET", proto.API_LIVE_STATE)
            self.assertTrue(st["control_delta"]["estop"])
            self.assertTrue(st["scheduler"]["estop_active"])
            self.assertFalse(st["scheduler"]["locked"])
        finally:
            mock_srv.shutdown()
            mock_srv.server_close()
            mock_th.join(timeout=2.0)

    def test_local_ov25_streaming_protocol_and_cleanup(self) -> None:
        """验证 local_ov25_streaming 严格遵循 timestamp_sec、max_responses<=2、SSE 告警、取消与 close 清理。"""
        from http.server import BaseHTTPRequestHandler

        rec: dict[str, Any] = {
            "create_body": None,
            "messages": [],
            "cancelled_rids": [],
            "closed_sids": [],
        }
        sse_gate = threading.Event()

        class _MockOvStreamingHandler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                if self.path == "/v1/models":
                    self.send_response(404)
                    self.end_headers()
                    return
                if self.path == "/health":
                    body = json.dumps({"status": "ok", "model": "llava-ov-2.5-9b-fp8"}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if self.path == "/v1/ov/sessions/ov_sess_1/events":
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                    self.end_headers()
                    evs = [
                        ("input.done", {"latency_ms": 143.7}),
                        ("response.created", {"response_id": "resp_42"}),
                        ("response.output_text.done", {"text": "<silence>"}),
                        ("response.output_text.done", {"text": "检测到白色奶流开始落入绿色咖啡杯。", "latency_ms": 551.3, "decode_tps": 39.2}),
                    ]
                    for name, data in evs:
                        self.wfile.write(f"event: {name}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n".encode("utf-8"))
                        self.wfile.flush()
                        time.sleep(0.03)
                    sse_gate.wait(timeout=4.0)
                    try:
                        self.wfile.write(b"event: session.closed\ndata: {}\n\n")
                        self.wfile.flush()
                    except OSError:
                        pass
                    return
                self.send_response(404)
                self.end_headers()

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8")) if length > 0 else {}
                if self.path == "/v1/ov/sessions":
                    rec["create_body"] = body
                    out = json.dumps({"session_id": "ov_sess_1"}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(out)))
                    self.end_headers()
                    self.wfile.write(out)
                    return
                if self.path == "/v1/ov/sessions/ov_sess_1/messages":
                    rec["messages"].append(body)
                    out = json.dumps({"ok": True}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(out)))
                    self.end_headers()
                    self.wfile.write(out)
                    return
                if self.path == "/v1/ov/sessions/ov_sess_1/close":
                    rec["closed_sids"].append("ov_sess_1")
                    sse_gate.set()
                    out = json.dumps({"closed": True}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(out)))
                    self.end_headers()
                    self.wfile.write(out)
                    return
                self.send_response(404)
                self.end_headers()

            def do_DELETE(self):
                if "/responses/" in self.path:
                    rid = self.path.rsplit("/", 1)[-1]
                    rec["cancelled_rids"].append(rid)
                    self.send_response(200)
                    self.end_headers()
                    return
                self.send_response(200)
                self.end_headers()

        mock_srv, mock_th, mock_port = self._start_mock_http_server(_MockOvStreamingHandler)
        try:
            port = self._start_server()
            op_hdr = {proto.HEADER_OPERATOR_TOKEN: self.op_token}
            _http_request(
                port,
                "POST",
                f"{proto.API_LIVE_FRAME}?channel=head",
                body=self.sample_jpeg,
                headers={"Content-Type": "image/jpeg"},
            )

            code, sres = _http_json(
                port,
                "POST",
                proto.API_BRAIN_START,
                body={
                    "provider": "local_ov25_streaming",
                    "local_streaming_url": f"http://127.0.0.1:{mock_port}",
                    "channel": "head",
                    "fps": 4.0,
                    "max_seconds": 15,
                    "fallback_to_gemini": False,
                },
                headers=op_hdr,
            )
            self.assertEqual(code, 200)
            self.assertEqual(sres["brain"]["provider"], "local_ov25_streaming")

            for _ in range(40):
                _, bst = _http_json(port, "GET", proto.API_BRAIN_STATUS)
                if bst["recent_transcripts"] and len(rec["messages"]) >= 1:
                    break
                time.sleep(0.05)

            self.assertIsNotNone(rec["create_body"])
            self.assertEqual(rec["create_body"]["max_responses"], 2)
            self.assertEqual(rec["create_body"]["max_response_tokens"], 96)
            self.assertGreaterEqual(len(rec["messages"]), 1)
            # 推帧消息必须携带 timestamp_sec（评估报告硬要求）
            self.assertIn("timestamp_sec", rec["messages"][0])
            self.assertIn("timestamp_sec", rec["messages"][0]["content"][0])
            # <silence> 必须被过滤，真实中文告警已入对话流
            texts = [t["text"] for t in bst["recent_transcripts"]]
            self.assertNotIn("<silence>", texts)
            self.assertIn("检测到白色奶流开始落入绿色咖啡杯。", texts)
            self.assertIsNotNone(bst["latencies"]["frame_ingest_ms_p50"])
            self.assertIsNotNone(bst["latencies"]["decode_tps_p50"])

            # 发送打断指令验证调用 DELETE /responses/resp_42
            code, _ = _http_json(
                port,
                "POST",
                proto.API_BRAIN_COMMAND,
                body={"text": "描述一下奶缸高度", "interrupt": True},
                headers=op_hdr,
            )
            self.assertEqual(code, 200)
            self.assertIn("resp_42", rec["cancelled_rids"])

            # 停止大脑验证严格调用 POST /v1/ov/sessions/ov_sess_1/close
            code, _ = _http_json(port, "POST", proto.API_BRAIN_STOP, body={}, headers=op_hdr)
            self.assertEqual(code, 200)
            self.assertIn("ov_sess_1", rec["closed_sids"])
        finally:
            sse_gate.set()
            mock_srv.shutdown()
            mock_srv.server_close()
            mock_th.join(timeout=2.0)

    def test_auto_provider_fallback_and_runtime_degradation(self) -> None:
        """验证 auto 探活失败自动降级 Gemini、禁回退报 503、及运行中连续 3 次本地失败自动切换 Gemini Live。"""
        from http.server import BaseHTTPRequestHandler
        import socket

        # 找一个确定未监听的本地端口
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("127.0.0.1", 0))
            dead_port = s.getsockname()[1]

        gemini_rec = {
            "connected": False,
            "closed": False,
            "video_frames": [],
            "realtime_texts": [],
            "interrupt_calls": [],
            "tool_responses": [],
        }

        port = self._start_server(
            brain_session_factory=lambda _opts: _MockLiveSession(gemini_rec, []),
        )
        op_hdr = {proto.HEADER_OPERATOR_TOKEN: self.op_token}

        # 1) fallback_to_gemini=False + 不可达端点 -> 清晰返回 503
        code, err503 = _http_json(
            port,
            "POST",
            proto.API_BRAIN_START,
            body={
                "provider": "local_ov25_openai",
                "local_base_url": f"http://127.0.0.1:{dead_port}",
                "fallback_to_gemini": False,
            },
            headers=op_hdr,
        )
        self.assertEqual(code, 503)
        self.assertEqual(err503["provider"], "local_ov25_openai")

        # 2) provider="auto" + 不可达本地端点 + fallback_to_gemini=True -> 自动降级回退 gemini_live
        code, res_fb = _http_json(
            port,
            "POST",
            proto.API_BRAIN_START,
            body={
                "provider": "auto",
                "local_base_url": f"http://127.0.0.1:{dead_port}",
                "fallback_to_gemini": True,
                "max_seconds": 15,
            },
            headers=op_hdr,
        )
        self.assertEqual(code, 200)
        self.assertEqual(res_fb["brain"]["provider"], "gemini_live")
        self.assertEqual(res_fb["brain"]["requested_provider"], "auto")
        self.assertTrue(res_fb["brain"]["fallback_active"])
        self.assertTrue(res_fb["brain"]["fallback_reason"])
        for _ in range(30):
            if gemini_rec["connected"]:
                break
            time.sleep(0.05)
        self.assertTrue(gemini_rec["connected"])
        _http_json(port, "POST", proto.API_BRAIN_STOP, body={}, headers=op_hdr)

        # 3) 运行中连续 3 次本地 500 故障 -> 自动在运行态无缝回退到 gemini_live
        fail_hits = {"n": 0}

        class _FlakyVllmHandler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                body = json.dumps({"data": [{"id": "llava-ov-2.5-9b-fp8"}]}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                _ = self.rfile.read(length)
                fail_hits["n"] += 1
                self.send_response(500)
                self.end_headers()
                self.wfile.write(b"vllm internal error")

        gemini_rec["connected"] = False
        flaky_srv, flaky_th, flaky_port = self._start_mock_http_server(_FlakyVllmHandler)
        try:
            code, res_rt = _http_json(
                port,
                "POST",
                proto.API_BRAIN_START,
                body={
                    "provider": "local_ov25_openai",
                    "local_base_url": f"http://127.0.0.1:{flaky_port}",
                    "fallback_to_gemini": True,
                    "watch_interval_s": 0.2,
                    "max_seconds": 15,
                },
                headers=op_hdr,
            )
            self.assertEqual(code, 200)
            self.assertEqual(res_rt["brain"]["provider"], "local_ov25_openai")
            time.sleep(0.1)

            # 连续发 3 条指令触发 3 次 500 失败
            for i in range(3):
                _http_json(
                    port,
                    "POST",
                    proto.API_BRAIN_COMMAND,
                    body={"text": f"检测杯口状态 #{i}", "interrupt": False},
                    headers=op_hdr,
                )
                time.sleep(0.15)

            for _ in range(40):
                _, bst = _http_json(port, "GET", proto.API_BRAIN_STATUS)
                if bst["provider"] == "gemini_live" and bst["fallback_active"] and gemini_rec["connected"]:
                    break
                time.sleep(0.08)

            self.assertGreaterEqual(fail_hits["n"], 3)
            self.assertEqual(bst["provider"], "gemini_live")
            self.assertTrue(bst["fallback_active"])
            self.assertIn("连续失败", bst["fallback_reason"] or "")
            self.assertTrue(gemini_rec["connected"])
            _http_json(port, "POST", proto.API_BRAIN_STOP, body={}, headers=op_hdr)
        finally:
            flaky_srv.shutdown()
            flaky_srv.server_close()
            flaky_th.join(timeout=2.0)

    def test_hot_switch_provider_and_local_asr_pipeline(self) -> None:
        """验证 POST /api/brain/provider 热切换/一键回滚与挂载 LOCAL_ASR_URL 的语音->9B 闭环。"""
        from http.server import BaseHTTPRequestHandler

        asr_rec: dict[str, Any] = {"hits": 0, "got_wav_header": False}

        class _MockLocalAsrAndVllmHandler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                if self.path == "/v1/models":
                    body = json.dumps({"data": [{"id": "llava-ov-2.5-9b-fp8"}]}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                self.send_response(404)
                self.end_headers()

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                if self.path == "/v1/audio/transcriptions":
                    asr_rec["hits"] += 1
                    asr_rec["got_wav_header"] = (b"RIFF" in raw and b"WAVE" in raw)
                    out = json.dumps({"text": "压低三毫米"}, ensure_ascii=False).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(out)))
                    self.end_headers()
                    self.wfile.write(out)
                    return
                if self.path == "/v1/chat/completions":
                    reply = json.dumps(
                        {
                            "speech": "已收到语音转写指令，压低三毫米。",
                            "tool_calls": [{"name": "nudge_z", "args": {"dz_mm": -3.0, "reason": "语音压低"}}],
                        },
                        ensure_ascii=False,
                    )
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                    self.end_headers()
                    self.wfile.write(
                        f"data: {json.dumps({'choices': [{'delta': {'content': reply}}]}, ensure_ascii=False)}\n\n".encode("utf-8")
                    )
                    self.wfile.write(b"data: [DONE]\n\n")
                    self.wfile.flush()
                    return
                self.send_response(404)
                self.end_headers()

        mock_srv, mock_th, mock_port = self._start_mock_http_server(_MockLocalAsrAndVllmHandler)
        gemini_rec = {
            "connected": False,
            "closed": False,
            "video_frames": [],
            "realtime_texts": [],
            "interrupt_calls": [],
            "tool_responses": [],
        }
        try:
            port = self._start_server(
                brain_session_factory=lambda _opts: _MockLiveSession(gemini_rec, []),
            )
            op_hdr = {proto.HEADER_OPERATOR_TOKEN: self.op_token}

            # 未带口令调用 /api/brain/provider -> 403
            code, _ = _http_json(port, "POST", "/api/brain/provider", body={"provider": "auto"})
            self.assertEqual(code, 403)

            # 热配置为 local_ov25_openai + 本地 ASR + 探活
            code, pres = _http_json(
                port,
                "POST",
                "/api/brain/provider",
                body={
                    "provider": "local_ov25_openai",
                    "local_base_url": f"http://127.0.0.1:{mock_port}",
                    "local_asr_url": f"http://127.0.0.1:{mock_port}",
                    "fallback_to_gemini": True,
                    "probe": True,
                },
                headers=op_hdr,
            )
            self.assertEqual(code, 200)
            self.assertTrue(pres["probe"]["ok"])
            self.assertEqual(pres["brain"]["configured_provider"], "local_ov25_openai")
            self.assertTrue(pres["brain"]["asr_configured"])
            self.assertTrue(pres["brain"]["voice_supported"])

            # 不传 provider 直接 start，自动使用刚热配置的 local_ov25_openai
            code, _ = _http_json(port, "POST", proto.API_BRAIN_START, body={"channel": "head"}, headers=op_hdr)
            self.assertEqual(code, 200)
            time.sleep(0.1)

            # 发 16kHz PCM 分片 + end=1 -> 触发本地 WAV ASR -> 自动驱动 9B 执行 nudge_z(-3.0)
            pcm = b"\x00\x01" * 1600
            code, _ = _http_json(
                port,
                "POST",
                "/api/brain/audio",
                body=pcm,
                headers={**op_hdr, "Content-Type": "application/octet-stream"},
            )
            self.assertEqual(code, 200)
            code, aend = _http_json(
                port,
                "POST",
                "/api/brain/audio?end=1",
                body=b"",
                headers={**op_hdr, "Content-Type": "application/octet-stream"},
            )
            self.assertEqual(code, 200)
            self.assertEqual(aend["asr_text"], "压低三毫米")
            self.assertEqual(asr_rec["hits"], 1)
            self.assertTrue(asr_rec["got_wav_header"])

            for _ in range(40):
                _, d = _http_json(port, "GET", "/api/live/control_delta")
                if d["dz_mm"] == -3.0:
                    break
                time.sleep(0.05)
            self.assertEqual(d["dz_mm"], -3.0)

            # 一键热回滚回 gemini_live（restart_if_running=True 不重启 Hub 服务！）
            code, rb = _http_json(
                port,
                "POST",
                "/api/brain/provider",
                body={"provider": "gemini_live", "model": "gemini-3.8-live", "restart_if_running": True},
                headers=op_hdr,
            )
            self.assertEqual(code, 200)
            self.assertTrue(rb["restarted"])
            self.assertEqual(rb["brain"]["provider"], "gemini_live")
            self.assertTrue(rb["brain"]["running"])
            _http_json(port, "POST", proto.API_BRAIN_STOP, body={}, headers=op_hdr)
        finally:
            mock_srv.shutdown()
            mock_srv.server_close()
            mock_th.join(timeout=2.0)

    def test_local_pcm_energy_vad_auto_segmentation_and_fast_estop(self) -> None:
        """验证持续对话模式下 16kHz PCM 能量 VAD（550ms 静音自动切句）-> 本地 ASR -> 9B 与 <5ms 语音急停直通。"""
        from array import array
        from http.server import BaseHTTPRequestHandler
        import math

        def _make_pcm_tone(duration_ms: int, amp: int = 9000, freq_hz: float = 440.0) -> bytes:
            n = int(16000 * duration_ms / 1000)
            arr = array("h", (int(amp * math.sin(2.0 * math.pi * freq_hz * i / 16000.0)) for i in range(n)))
            return arr.tobytes()

        def _make_pcm_silence(duration_ms: int) -> bytes:
            n = int(16000 * duration_ms / 1000)
            return b"\x00\x00" * n

        asr_responses = ["往右偏五毫米", "立刻急停！"]
        rec: dict[str, Any] = {"asr_hits": 0, "llm_hits": 0, "health_hits": 0, "wav_sizes": []}

        class _MockVadAsrAndVllmHandler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                if self.path == "/v1/models":
                    body = json.dumps({"data": [{"id": "llava-ov-2.5-9b-fp8"}]}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if self.path == "/health":
                    rec["health_hits"] += 1
                    body = json.dumps({"ok": True, "engine": "sherpa-onnx-mock", "device": "cpu"}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                self.send_response(404)
                self.end_headers()

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                if self.path == "/v1/audio/transcriptions":
                    idx = rec["asr_hits"]
                    rec["asr_hits"] += 1
                    rec["wav_sizes"].append(len(raw))
                    txt = asr_responses[idx] if idx < len(asr_responses) else "收到"
                    out = json.dumps({"text": txt}, ensure_ascii=False).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(out)))
                    self.end_headers()
                    self.wfile.write(out)
                    return
                if self.path == "/v1/chat/completions":
                    rec["llm_hits"] += 1
                    reply = json.dumps(
                        {
                            "speech": "已收到持续语音，右移五毫米。",
                            "tool_calls": [{"name": "nudge_xy", "args": {"dy_mm": -5.0, "reason": "VAD语音右移"}}],
                        },
                        ensure_ascii=False,
                    )
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                    self.end_headers()
                    self.wfile.write(
                        f"data: {json.dumps({'choices': [{'delta': {'content': reply}}]}, ensure_ascii=False)}\n\n".encode("utf-8")
                    )
                    self.wfile.write(b"data: [DONE]\n\n")
                    self.wfile.flush()
                    return
                self.send_response(404)
                self.end_headers()

        mock_srv, mock_th, mock_port = self._start_mock_http_server(_MockVadAsrAndVllmHandler)
        try:
            port = self._start_server()
            op_hdr = {proto.HEADER_OPERATOR_TOKEN: self.op_token}
            base = f"http://127.0.0.1:{mock_port}"

            # 1. 热配置同时传入 9B 与 ASR URL 并做双端点探活
            code, pres = _http_json(
                port,
                "POST",
                "/api/brain/provider",
                body={
                    "provider": "local_ov25_openai",
                    "local_base_url": base,
                    "local_asr_url": base,
                    "probe": True,
                },
                headers=op_hdr,
            )
            self.assertEqual(code, 200)
            self.assertTrue(pres["probe"]["ok"])
            self.assertTrue(pres["probe"]["asr"]["ok"])
            self.assertGreaterEqual(rec["health_hits"], 1)
            self.assertEqual(pres["brain"]["local_asr_endpoint"], base)
            self.assertTrue(pres["brain"]["needs_browser_tts"])

            # 启动本地大脑（无需额外 sleep，验证 ready_ev 无竞态窗口）
            code, sres = _http_json(
                port,
                "POST",
                proto.API_BRAIN_START,
                body={"channel": "head", "watch_interval_s": 20.0},
                headers=op_hdr,
            )
            self.assertEqual(code, 200)
            self.assertEqual(sres["brain"]["provider"], "local_ov25_openai")

            audio_hdr = {**op_hdr, "Content-Type": "application/octet-stream"}

            # 2. 持续推送 8 包 160ms（1.28s）纯静音：绝不能误触发 ASR
            sil_160 = _make_pcm_silence(160)
            for _ in range(8):
                code, ares = _http_json(port, "POST", "/api/brain/audio", body=sil_160, headers=audio_hdr)
                self.assertEqual(code, 200)
                self.assertFalse(ares["vad_triggered"])
                self.assertEqual(ares["utterances"], 0)
            self.assertEqual(rec["asr_hits"], 0)

            # 3. 持续对话第一句：4 包 160ms（640ms）人声 + 2 包 160ms（320ms < 550ms，不应切句）+ 2 包 160ms（累计 640ms >= 550ms，自动切句！）
            voice_160 = _make_pcm_tone(160, amp=9500)
            for _ in range(4):
                code, ares = _http_json(port, "POST", "/api/brain/audio", body=voice_160, headers=audio_hdr)
                self.assertEqual(code, 200)
                self.assertEqual(ares["utterances"], 0)
            for _ in range(2):
                code, ares = _http_json(port, "POST", "/api/brain/audio", body=sil_160, headers=audio_hdr)
                self.assertEqual(code, 200)
                self.assertEqual(ares["utterances"], 0)
            self.assertEqual(rec["asr_hits"], 0)

            triggered_res: dict[str, Any] | None = None
            for _ in range(2):
                code, ares = _http_json(port, "POST", "/api/brain/audio", body=sil_160, headers=audio_hdr)
                self.assertEqual(code, 200)
                if ares["utterances"] > 0:
                    triggered_res = ares
            self.assertIsNotNone(triggered_res)
            self.assertTrue(triggered_res["vad_triggered"])
            self.assertEqual(triggered_res["asr_text"], "往右偏五毫米")
            self.assertFalse(triggered_res["fast_estop"])
            self.assertEqual(rec["asr_hits"], 1)

            # 等待本地 9B 执行 nudge_xy(dy_mm=-5.0)
            for _ in range(40):
                _, delta = _http_json(port, "GET", "/api/live/control_delta")
                if delta["dy_mm"] == -5.0:
                    break
                time.sleep(0.05)
            self.assertEqual(delta["dy_mm"], -5.0)
            llm_hits_before_estop = rec["llm_hits"]
            self.assertGreaterEqual(llm_hits_before_estop, 1)

            # 4. 第一句已被 VAD 切走后再发静音并闭麦 ?end=1：不应重复把尾部静音送 ASR
            code, ares = _http_json(port, "POST", "/api/brain/audio", body=sil_160, headers=audio_hdr)
            self.assertEqual(code, 200)
            code, end_res = _http_json(port, "POST", "/api/brain/audio?end=1", body=b"", headers=audio_hdr)
            self.assertEqual(code, 200)
            self.assertEqual(end_res["utterances"], 0)
            self.assertEqual(rec["asr_hits"], 1)

            # 5. 第二句持续流（不发 ?end=1）：说出急停指令 -> VAD 自动切句 -> <5ms 急停直通（绝不再调 9B，并安全联动停机！）
            for _ in range(3):
                _http_json(port, "POST", "/api/brain/audio", body=voice_160, headers=audio_hdr)
            estop_res: dict[str, Any] | None = None
            for _ in range(4):
                code, ares = _http_json(port, "POST", "/api/brain/audio", body=sil_160, headers=audio_hdr)
                if code == 200 and ares.get("utterances", 0) > 0:
                    estop_res = ares
                    break
                self.assertEqual(code, 200)
            self.assertIsNotNone(estop_res)
            self.assertTrue(estop_res["vad_triggered"])
            self.assertEqual(estop_res["asr_text"], "立刻急停！")
            self.assertTrue(estop_res["fast_estop"])
            self.assertLess(estop_res["fast_estop_ms"], 50.0)
            self.assertEqual(rec["asr_hits"], 2)

            _, delta2 = _http_json(port, "GET", "/api/live/control_delta")
            self.assertTrue(delta2["estop"])
            time.sleep(0.15)
            # 确认急停直通未额外请求 9B
            self.assertEqual(rec["llm_hits"], llm_hits_before_estop)

            # 6. 验证 /api/brain/status 暴露 asr_ms_p50、vad、安全联动停机与递增 transcript seq
            code, bst = _http_json(port, "GET", proto.API_BRAIN_STATUS)
            self.assertEqual(code, 200)
            self.assertFalse(bst["running"])
            self.assertIsNotNone(bst["latencies"]["asr_ms_p50"])
            self.assertGreaterEqual(bst["vad"]["utterances_emitted"], 2)
            seqs = [t.get("seq") for t in bst["recent_transcripts"]]
            self.assertTrue(all(isinstance(s, int) and s > 0 for s in seqs))
            self.assertEqual(seqs, sorted(seqs))
            self.assertEqual(len(seqs), len(set(seqs)))
        finally:
            mock_srv.shutdown()
            mock_srv.server_close()
            mock_th.join(timeout=2.0)

    def test_local_direction_sign_guard_all_six_axes(self) -> None:
        """验证本地 9B 确定性 6 方向符号防反转兜底（左+dy/右-dy/前+dx/后-dx/高+dz/低-dz）及端到端落盘修正。"""
        from http.server import BaseHTTPRequestHandler
        from embodied_hub import brain_providers as bp

        # 1. 6 方向单测（故意喂入反向错误符号，全部应确定性翻回正确方向）
        cases = [
            ("往左偏10毫米", "nudge_xy", {"dx_mm": 0.0, "dy_mm": -10.0}, "dy_mm", 10.0),
            ("往右偏8毫米", "nudge_xy", {"dx_mm": 0.0, "dy_mm": 8.0}, "dy_mm", -8.0),
            ("往前移4毫米", "nudge_xy", {"dx_mm": -4.0, "dy_mm": 0.0}, "dx_mm", 4.0),
            ("往后退5毫米", "nudge_xy", {"dx_mm": 5.0, "dy_mm": 0.0}, "dx_mm", -5.0),
            ("抬高5毫米", "nudge_z", {"dz_mm": -5.0}, "dz_mm", 5.0),
            ("压低6毫米", "nudge_z", {"dz_mm": 6.0}, "dz_mm", -6.0),
            ("加大倾角3度", "adjust_tilt", {"delta_deg": 3.0}, "delta_deg", -3.0),
            ("回正2度", "adjust_tilt", {"delta_deg": -2.0}, "delta_deg", 2.0),
            # 否定词不误判：排除“别往左”，仅命中“往右” -> -6.0
            ("别往左，往右偏6毫米", "nudge_xy", {"dx_mm": 0.0, "dy_mm": 6.0}, "dy_mm", -6.0),
        ]
        for text, tool, raw_args, key, expected in cases:
            fixed, note = bp.enforce_local_direction_sign_guard(text, tool, raw_args)
            self.assertAlmostEqual(fixed[key], expected, places=3, msg=f"case={text!r} fixed={fixed}")
            self.assertIsNotNone(note, msg=f"case={text!r} 应记录符号防反转说明")

        # 单轴错位纠偏：只说“往左偏7毫米”但 9B 误填到 dx_mm=-7
        fixed_axis, axis_note = bp.enforce_local_direction_sign_guard(
            "往左偏7毫米", "nudge_xy", {"dx_mm": -7.0, "dy_mm": 0.0}
        )
        self.assertEqual(fixed_axis["dx_mm"], 0.0)
        self.assertEqual(fixed_axis["dy_mm"], 7.0)
        self.assertIn("轴向纠偏", axis_note or "")

        # 无明确方向词或正反同时出现：严禁误伤
        untouched, note_none = bp.enforce_local_direction_sign_guard(
            "微调对准杯心", "nudge_xy", {"dx_mm": -2.0, "dy_mm": -3.0}
        )
        self.assertEqual(untouched["dy_mm"], -3.0)
        self.assertIsNone(note_none)

        # 2. 端到端闭环：Mock 本地 9B 故意输出反符号(左移给 -10, 抬高给 -5)，验证落盘自动纠偏为 +10 / +5
        class _MockReversedSignVllmHandler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                if self.path == "/v1/models":
                    body = json.dumps({"data": [{"id": "llava-ov-2.5-9b-fp8"}]}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                self.send_response(404)
                self.end_headers()

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                _ = self.rfile.read(length)
                if self.path == "/v1/chat/completions":
                    reply = json.dumps(
                        {
                            "speech": "收到，左移10毫米并抬高5毫米。",
                            "tool_calls": [
                                {"name": "nudge_xy", "args": {"dy_mm": -10.0, "reason": "错误反符号"}},
                                {"name": "nudge_z", "args": {"dz_mm": -5.0, "reason": "错误反符号"}},
                            ],
                        },
                        ensure_ascii=False,
                    )
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                    self.end_headers()
                    self.wfile.write(
                        f"data: {json.dumps({'choices': [{'delta': {'content': reply}}]}, ensure_ascii=False)}\n\n".encode("utf-8")
                    )
                    self.wfile.write(b"data: [DONE]\n\n")
                    self.wfile.flush()
                    return
                self.send_response(404)
                self.end_headers()

        mock_srv, mock_th, mock_port = self._start_mock_http_server(_MockReversedSignVllmHandler)
        try:
            port = self._start_server()
            op_hdr = {proto.HEADER_OPERATOR_TOKEN: self.op_token}
            code, _ = _http_json(
                port,
                "POST",
                proto.API_BRAIN_START,
                body={
                    "provider": "local_ov25_openai",
                    "local_base_url": f"http://127.0.0.1:{mock_port}",
                    "channel": "head",
                    "watch_interval_s": 20.0,
                },
                headers=op_hdr,
            )
            self.assertEqual(code, 200)
            code, _ = _http_json(
                port,
                "POST",
                proto.API_BRAIN_COMMAND,
                body={"text": "往左偏10毫米，抬高5毫米", "interrupt": True},
                headers=op_hdr,
            )
            self.assertEqual(code, 200)
            for _ in range(40):
                _, delta = _http_json(port, "GET", "/api/live/control_delta")
                if delta["dy_mm"] == 10.0 and delta["dz_mm"] == 5.0:
                    break
                time.sleep(0.05)
            self.assertEqual(delta["dy_mm"], 10.0)
            self.assertEqual(delta["dz_mm"], 5.0)

            _, bst = _http_json(port, "GET", proto.API_BRAIN_STATUS)
            notes = " ".join(str(a.get("guard_note") or "") for a in bst["recent_actions"])
            self.assertIn("符号防反转", notes)
            _http_json(port, "POST", proto.API_BRAIN_STOP, body={}, headers=op_hdr)
        finally:
            mock_srv.shutdown()
            mock_srv.server_close()
            mock_th.join(timeout=2.0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
