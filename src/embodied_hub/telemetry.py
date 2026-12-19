"""Embodied Hub — 零强依赖防阻塞实时推流客户端 SDK。

核心设计原则（真机控制环零干扰）：
1. 仅依赖 Python 标准库（兼容 Python 3.10 ~ 3.14、Windows / Linux / macOS），JPEG 编码优先使用 cv2，
   不可用时自动回退 PIL；若调用方直接传入 JPEG bytes 则零外部依赖直接发送。
2. 容量=1 覆盖式信箱（按视频通道独立维护最新一帧 + 独立叠加层信箱 + 有界事件队列），
   主线程 `push_frame` / `push_event` / `push_metric` / `push_step` / `push_image` / `push_overlay`
   只做微秒级内存入箱并唤醒后台守护线程，实测主线程耗时 < 0.5 ms，且绝不向调用方抛异常。
3. 后台低优先级守护线程负责 JPEG 编码与持久 HTTP Keep-Alive 推送：
   - 单次 HTTP 超时默认 0.25s，直连目标地址不经过系统代理（规避本机/内网走代理失败）；
   - 连续失败自动触发指数退避熔断（Circuit Breaker），远端断网/宕机时主线程无感知、
     不堆积内存、不阻塞控制循环；网络恢复后半开探测自动重连。
"""

from __future__ import annotations

import base64
import collections
import ctypes
import http.client
import io
import json
import math
import os
import sys
import threading
import time
import urllib.parse
from dataclasses import dataclass
from typing import Any, Mapping, Sequence

# 允许以任意工作目录直接运行或导入，优先复用 embodied_hub.protocol
_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

try:
    from embodied_hub.protocol import (
        API_LIVE_EVENT,
        API_LIVE_FRAME,
        API_LIVE_SESSION,
        DEFAULT_FRAME_MAX_BYTES,
        HEADER_INGEST_TOKEN,
        HEADER_OVERLAY_JSON,
        EVENT_KINDS,
        encode_overlay_header,
        generate_session_id,
        json_dumps_bytes,
        make_event_envelope,
        make_session_body,
        sanitize_channel,
        sanitize_id,
    )
except Exception:
    # 独立单文件拷贝到真机时也能零依赖运行
    API_LIVE_SESSION = "/api/live/session"
    API_LIVE_FRAME = "/api/live/frame"
    API_LIVE_EVENT = "/api/live/event"
    DEFAULT_FRAME_MAX_BYTES = 2 * 1024 * 1024
    HEADER_INGEST_TOKEN = "X-Hub-Ingest-Token"
    HEADER_OVERLAY_JSON = "X-Overlay-Json"
    EVENT_KINDS = ("metric", "step", "event", "image", "overlay")

    def sanitize_id(value: Any, fallback: str = "default", max_len: int = 64) -> str:
        raw = str(value or "").strip()
        cleaned = "".join(c if (c.isalnum() or c in "._-") else "_" for c in raw).strip("._-")
        return (cleaned[:max_len] or fallback) if cleaned else fallback

    def sanitize_channel(channel: Any, fallback: str = "head") -> str:
        return sanitize_id(channel, fallback=fallback, max_len=48)

    def generate_session_id(prefix: str = "sess") -> str:
        return f"{sanitize_id(prefix, 'sess', 24)}_{int(time.time() * 1000)}"

    def json_dumps_bytes(obj: Any) -> bytes:
        return json.dumps(obj, ensure_ascii=False, separators=(",", ":"), default=str).encode("utf-8")

    def encode_overlay_header(overlay: Mapping[str, Any], mode: str = "base64") -> str:
        raw = json_dumps_bytes(dict(overlay))
        if mode == "url":
            return urllib.parse.quote(raw.decode("utf-8"), safe="")
        return base64.urlsafe_b64encode(raw).decode("ascii")

    def make_session_body(
        task_name: str,
        source: str,
        *,
        session_id: str | None = None,
        steps: Sequence[Mapping[str, Any]] | None = None,
        meta: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        return {
            "session_id": sanitize_id(session_id) if session_id else generate_session_id(),
            "task_name": str(task_name or "未命名任务"),
            "source": str(source or "unknown"),
            "steps": list(steps or ()),
            "meta": dict(meta or {}),
        }

    def make_event_envelope(
        kind: str,
        payload: Mapping[str, Any],
        *,
        session_id: str | None = None,
        ts: float | None = None,
    ) -> dict[str, Any]:
        out: dict[str, Any] = {
            "kind": str(kind),
            "ts": time.time() if ts is None else float(ts),
            "payload": dict(payload),
        }
        if session_id:
            out["session_id"] = sanitize_id(session_id)
        return out


# ---------------------------------------------------------------------------
# 可选图像编码后端（延迟按需检测：优先 cv2，无则 PIL）
# ---------------------------------------------------------------------------

_CV2_MOD: Any = None
_CV2_CHECKED = False
_PIL_IMAGE_MOD: Any = None
_PIL_CHECKED = False


def _get_cv2() -> Any:
    global _CV2_MOD, _CV2_CHECKED
    if not _CV2_CHECKED:
        _CV2_CHECKED = True
        try:
            import cv2  # type: ignore[import-not-found]
            _CV2_MOD = cv2
        except Exception:
            _CV2_MOD = None
    return _CV2_MOD


def _get_pil_image() -> Any:
    global _PIL_IMAGE_MOD, _PIL_CHECKED
    if not _PIL_CHECKED:
        _PIL_CHECKED = True
        try:
            from PIL import Image  # type: ignore[import-not-found]
            _PIL_IMAGE_MOD = Image
        except Exception:
            _PIL_IMAGE_MOD = None
    return _PIL_IMAGE_MOD


def encode_jpeg(
    image: Any,
    *,
    quality: int = 78,
    max_width: int = 0,
    is_bgr: bool = True,
    backend: str = "auto",
) -> bytes | None:
    """将 bytes / numpy.ndarray / PIL.Image 编码为 JPEG 字节流。

    - 若 `image` 本身已是 bytes / bytearray / memoryview，则原样返回（假设已是有效图像字节）。
    - `backend="auto"` 时优先使用 `cv2`，不可用时自动回退 `PIL`。
    - 任何异常均内部捕获并返回 `None`，确保永不抛出。
    """
    try:
        if image is None:
            return None
        if isinstance(image, (bytes, bytearray, memoryview)):
            raw = bytes(image)
            return raw if raw else None

        q = max(10, min(98, int(quality)))
        use_cv2 = backend in ("auto", "cv2")
        use_pil = backend in ("auto", "pil")

        # 检查是否 PIL.Image 对象
        pil_mod = _get_pil_image() if use_pil else None
        if pil_mod is not None and isinstance(image, pil_mod.Image):
            img_pil = image
            if max_width > 0 and img_pil.width > max_width:
                new_h = max(1, int(round(img_pil.height * (max_width / float(img_pil.width)))))
                img_pil = img_pil.resize((int(max_width), new_h))
            if img_pil.mode not in ("RGB", "L"):
                img_pil = img_pil.convert("RGB")
            buf = io.BytesIO()
            img_pil.save(buf, format="JPEG", quality=q, optimize=False)
            return buf.getvalue()

        # 按 numpy ndarray 路径编码
        shape = getattr(image, "shape", None)
        if shape is None or len(shape) not in (2, 3):
            return None

        # 1. 优先 cv2（极速 C++ JPEG 编码）
        if use_cv2:
            cv2 = _get_cv2()
            if cv2 is not None:
                arr = image
                if getattr(arr, "dtype", None) is not None and str(arr.dtype) != "uint8":
                    import numpy as np  # type: ignore[import-not-found]
                    arr = np.clip(arr, 0, 255).astype(np.uint8)
                if len(arr.shape) == 3 and arr.shape[2] == 3 and not is_bgr:
                    # RGB -> BGR（cv2.imencode 预期 BGR）
                    arr = arr[:, :, ::-1]
                elif len(arr.shape) == 3 and arr.shape[2] == 4:
                    arr = arr[:, :, :3] if is_bgr else arr[:, :, 2::-1]
                h, w = arr.shape[:2]
                if max_width > 0 and w > max_width:
                    new_h = max(1, int(round(h * (max_width / float(w)))))
                    arr = cv2.resize(arr, (int(max_width), new_h), interpolation=cv2.INTER_AREA)
                ok, encoded = cv2.imencode(".jpg", arr, [int(cv2.IMWRITE_JPEG_QUALITY), q])
                if ok:
                    return encoded.tobytes()

        # 2. 回退 PIL
        if use_pil:
            pil_mod = _get_pil_image()
            if pil_mod is not None:
                arr = image
                if getattr(arr, "dtype", None) is not None and str(arr.dtype) != "uint8":
                    import numpy as np  # type: ignore[import-not-found]
                    arr = np.clip(arr, 0, 255).astype(np.uint8)
                if len(arr.shape) == 3 and arr.shape[2] == 3 and is_bgr:
                    # BGR -> RGB（PIL 预期 RGB）
                    arr = arr[:, :, ::-1]
                elif len(arr.shape) == 3 and arr.shape[2] == 4:
                    arr = arr[:, :, 2::-1] if is_bgr else arr[:, :, :3]
                img_pil = pil_mod.fromarray(arr)
                if max_width > 0 and img_pil.width > max_width:
                    new_h = max(1, int(round(img_pil.height * (max_width / float(img_pil.width)))))
                    img_pil = img_pil.resize((int(max_width), new_h))
                if img_pil.mode not in ("RGB", "L"):
                    img_pil = img_pil.convert("RGB")
                buf = io.BytesIO()
                img_pil.save(buf, format="JPEG", quality=q, optimize=False)
                return buf.getvalue()

        return None
    except Exception:
        return None


def _is_supported_image_like(obj: Any) -> bool:
    """O(1) 轻量检查对象是否为 bytes / ndarray / PIL.Image，避免无效对象覆盖有效帧信箱。"""
    if obj is None:
        return False
    if isinstance(obj, (bytes, bytearray, memoryview)):
        return len(obj) > 0
    return hasattr(obj, "shape") or hasattr(obj, "save")


def _lower_current_thread_priority() -> None:
    """尽最大努力降低当前后台守护线程的调度优先级，绝不修改整个进程优先级。"""
    try:
        if sys.platform == "win32":
            kernel32 = ctypes.windll.kernel32  # type: ignore[attr-defined]
            handle = kernel32.GetCurrentThread()
            # THREAD_PRIORITY_BELOW_NORMAL = -1
            kernel32.SetThreadPriority(handle, -1)
    except Exception:
        pass


# ---------------------------------------------------------------------------
# 内部消息结构
# ---------------------------------------------------------------------------


@dataclass
class _FrameSlot:
    channel: str
    image: Any
    quality: int
    max_width: int
    fps: float | None
    overlay: Mapping[str, Any] | None
    is_bgr: bool
    ts: float


@dataclass
class _ImageEventTask:
    image: Any
    tag: str
    caption: str
    severity: str
    mime: str
    quality: int
    max_width: int
    is_bgr: bool
    ts: float


# ---------------------------------------------------------------------------
# 防阻塞轻量推流客户端
# ---------------------------------------------------------------------------


class LiveTelemetryClient:
    """防阻塞、带容量=1 覆盖信箱与指数退避熔断的通用具身推流客户端。

    用法示例::

        client = LiveTelemetryClient("http://127.0.0.1:8788", source="robot_sim")
        client.start_session("bimanual_demo", steps=[{"id": "s1", "label": "Align target"}])
        client.push_frame(frame_bgr, channel="head", fps=15.0)
        client.push_metric([{"key": "grip_mm", "label": "Gripper Width", "value": 42.1, "unit": "mm"}])
        client.push_step("s1", "done")
        client.close()
    """

    def __init__(
        self,
        hub_url: str | None = None,
        *,
        source: str = "robot",
        session_id: str | None = None,
        ingest_token: str | None = None,
        timeout: float = 0.25,
        failure_threshold: int = 3,
        backoff_base: float = 0.5,
        backoff_max: float = 15.0,
        max_event_queue: int = 64,
        max_frame_bytes: int = DEFAULT_FRAME_MAX_BYTES,
        enabled: bool = True,
        jpeg_backend: str = "auto",
    ) -> None:
        raw_url = (hub_url or "").strip().rstrip("/")
        self._enabled = bool(enabled and raw_url)
        self._hub_url = raw_url
        self._source = str(source or "robot")
        self._ingest_token = (ingest_token or "").strip()
        self._timeout = max(0.05, float(timeout))
        self._failure_threshold = max(1, int(failure_threshold))
        self._backoff_base = max(0.05, float(backoff_base))
        self._backoff_max = max(self._backoff_base, float(backoff_max))
        self._max_frame_bytes = max(16384, int(max_frame_bytes))
        self._jpeg_backend = str(jpeg_backend or "auto")

        self._scheme = "http"
        self._host = ""
        self._port = 80
        self._base_path = ""
        if self._enabled:
            try:
                parsed = urllib.parse.urlparse(raw_url)
                if parsed.scheme not in ("http", "https") or not parsed.hostname:
                    self._enabled = False
                else:
                    self._scheme = parsed.scheme
                    self._host = parsed.hostname
                    self._port = parsed.port or (443 if parsed.scheme == "https" else 80)
                    self._base_path = parsed.path.rstrip("/")
            except Exception:
                self._enabled = False

        self._session_id: str | None = sanitize_id(session_id) if session_id else None

        # 线程同步与容量=1 覆盖式信箱
        self._lock = threading.Lock()
        self._wake = threading.Event()
        self._idle = threading.Event()
        self._idle.set()
        self._stop = threading.Event()

        self._pending_session: dict[str, Any] | None = None
        self._frame_mailboxes: dict[str, _FrameSlot] = {}
        self._channel_order: collections.deque[str] = collections.deque()
        self._overlay_mailboxes: dict[str, tuple[float, dict[str, Any]]] = {}
        self._event_queue: collections.deque[tuple[str, Any]] = collections.deque(
            maxlen=max(8, int(max_event_queue))
        )

        # 熔断器状态
        self._consecutive_failures = 0
        self._circuit_open_until = 0.0
        self._conn: http.client.HTTPConnection | None = None

        # 运行统计
        self._frames_pushed = 0
        self._frames_sent = 0
        self._frames_dropped = 0
        self._events_pushed = 0
        self._events_sent = 0
        self._events_dropped = 0
        self._http_errors = 0
        self._last_error = ""
        self._last_ok_ts = 0.0

        self._worker: threading.Thread | None = None
        if self._enabled:
            self._worker = threading.Thread(
                target=self._worker_loop,
                name="LiveTelemetryWorker",
                daemon=True,
            )
            self._worker.start()

    # ------------------------------------------------------------------
    # 属性与生命周期
    # ------------------------------------------------------------------

    @property
    def enabled(self) -> bool:
        return self._enabled

    @property
    def session_id(self) -> str | None:
        return self._session_id

    @property
    def hub_url(self) -> str:
        return self._hub_url

    def __enter__(self) -> "LiveTelemetryClient":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def stats(self) -> dict[str, Any]:
        """返回线程安全的运行统计快照（永不抛异常）。"""
        try:
            with self._lock:
                now_m = time.monotonic()
                return {
                    "enabled": self._enabled,
                    "hub_url": self._hub_url,
                    "session_id": self._session_id,
                    "frames_pushed": self._frames_pushed,
                    "frames_sent": self._frames_sent,
                    "frames_dropped": self._frames_dropped,
                    "events_pushed": self._events_pushed,
                    "events_sent": self._events_sent,
                    "events_dropped": self._events_dropped,
                    "http_errors": self._http_errors,
                    "consecutive_failures": self._consecutive_failures,
                    "circuit_open": now_m < self._circuit_open_until,
                    "circuit_remaining_s": max(0.0, round(self._circuit_open_until - now_m, 3)),
                    "last_error": self._last_error,
                    "last_ok_ts": self._last_ok_ts,
                }
        except Exception:
            return {"enabled": False}

    def flush(self, timeout: float = 1.0) -> bool:
        """等待后台线程尽可能发送完当前缓冲任务（最多等待 timeout 秒，永不抛异常）。"""
        try:
            if not self._enabled or self._stop.is_set():
                return True
            deadline = time.monotonic() + max(0.0, float(timeout))
            while time.monotonic() < deadline:
                with self._lock:
                    empty = (
                        self._pending_session is None
                        and not self._frame_mailboxes
                        and not self._overlay_mailboxes
                        and not self._event_queue
                    )
                    circuit_open = time.monotonic() < self._circuit_open_until
                if empty and self._idle.is_set():
                    return True
                if circuit_open:
                    return False
                time.sleep(0.01)
            return False
        except Exception:
            return False

    def close(self, flush_timeout: float = 0.15) -> None:
        """优雅关闭后台线程与 HTTP 连接（永不抛异常）。"""
        try:
            if flush_timeout > 0 and self._enabled and not self._stop.is_set():
                self.flush(timeout=flush_timeout)
            self._stop.set()
            self._wake.set()
            worker = self._worker
            if worker is not None and worker.is_alive() and worker is not threading.current_thread():
                worker.join(timeout=max(0.3, self._timeout + 0.15))
            self._close_conn()
        except Exception:
            pass

    # ------------------------------------------------------------------
    # 主线程非阻塞信号原语（目标 < 0.5 ms，永不抛异常）
    # ------------------------------------------------------------------

    def start_session(
        self,
        task_name: str,
        *,
        source: str | None = None,
        session_id: str | None = None,
        steps: Sequence[Mapping[str, Any]] | None = None,
        meta: Mapping[str, Any] | None = None,
    ) -> str | None:
        """开启或更新一个中控台会话（非阻塞入箱，返回 session_id）。"""
        try:
            sid = sanitize_id(session_id) if session_id else (self._session_id or generate_session_id())
            self._session_id = sid
            if not self._enabled or self._stop.is_set():
                return sid
            body = make_session_body(
                task_name=task_name,
                source=source or self._source,
                session_id=sid,
                steps=steps,
                meta=meta,
            )
            with self._lock:
                self._pending_session = body
                self._events_pushed += 1
            self._wake.set()
            return sid
        except Exception:
            return self._session_id

    def push_frame(
        self,
        frame: Any,
        channel: str = "head",
        *,
        quality: int = 78,
        max_width: int = 0,
        fps: float | None = None,
        overlay: Mapping[str, Any] | None = None,
        is_bgr: bool = True,
        copy: bool = False,
    ) -> bool:
        """推送单帧视频到容量=1 覆盖式通道信箱（主线程微秒级返回，永不抛异常）。

        当通道中已有尚未发送的旧帧时，直接覆盖旧帧并计入 `frames_dropped`。
        """
        try:
            if not self._enabled or self._stop.is_set() or not _is_supported_image_like(frame):
                return False
            ch = sanitize_channel(channel, fallback="head")
            now_m = time.monotonic()

            # 若熔断开启中，快速丢帧返回，不占用锁与内存拷贝
            if now_m < self._circuit_open_until:
                with self._lock:
                    self._frames_pushed += 1
                    self._frames_dropped += 1
                return False

            frame_ref = frame
            if copy:
                copy_fn = getattr(frame, "copy", None)
                if callable(copy_fn):
                    frame_ref = copy_fn()

            slot = _FrameSlot(
                channel=ch,
                image=frame_ref,
                quality=int(quality),
                max_width=int(max_width),
                fps=float(fps) if fps is not None and math.isfinite(float(fps)) else None,
                overlay=dict(overlay) if isinstance(overlay, Mapping) else None,
                is_bgr=bool(is_bgr),
                ts=time.time(),
            )
            with self._lock:
                self._frames_pushed += 1
                if ch in self._frame_mailboxes:
                    self._frames_dropped += 1
                else:
                    self._channel_order.append(ch)
                self._frame_mailboxes[ch] = slot
            self._wake.set()
            return True
        except Exception:
            return False

    def push_metric(
        self,
        items: Sequence[Mapping[str, Any]] | Mapping[str, Any],
        *,
        ts: float | None = None,
    ) -> bool:
        """推送动态指标列表（kind="metric"）。"""
        try:
            if isinstance(items, Mapping):
                if "items" in items and isinstance(items["items"], Sequence):
                    payload: dict[str, Any] = {"items": [dict(x) for x in items["items"]]}
                elif "key" in items:
                    payload = {"items": [dict(items)]}
                else:
                    payload = {
                        "items": [
                            {"key": str(k), "label": str(k), "value": v, "level": "ok"}
                            for k, v in items.items()
                        ]
                    }
            else:
                payload = {"items": [dict(x) for x in items]}
            return self._enqueue_envelope("metric", payload, ts=ts)
        except Exception:
            return False

    push_metrics = push_metric

    def push_step(
        self,
        step_id: str,
        status: str = "running",
        *,
        detail: str | None = None,
        label: str | None = None,
        ts: float | None = None,
    ) -> bool:
        """推送动态步骤状态变更（kind="step"）。"""
        try:
            payload: dict[str, Any] = {
                "step_id": str(step_id),
                "status": str(status),
            }
            if detail is not None:
                payload["detail"] = str(detail)
            if label is not None:
                payload["label"] = str(label)
            return self._enqueue_envelope("step", payload, ts=ts)
        except Exception:
            return False

    def push_event(
        self,
        title: str | None = None,
        *,
        level: str = "info",
        reason: str | None = None,
        hint: str | None = None,
        step_id: str | None = None,
        capture_channel: str | None = None,
        kind: str | None = None,
        payload: Mapping[str, Any] | None = None,
        ts: float | None = None,
    ) -> bool:
        """推送通用事件（默认 kind="event"；也兼容传入 kind + payload 泛化信封）。"""
        try:
            # 泛化信封模式：push_event(kind="metric", payload={...})
            if kind is not None and payload is not None:
                return self._enqueue_envelope(str(kind), dict(payload), ts=ts)
            if title in EVENT_KINDS and payload is not None and kind is None:
                return self._enqueue_envelope(str(title), dict(payload), ts=ts)

            ev_payload: dict[str, Any] = {
                "level": str(level or "info"),
                "title": str(title or "状态更新"),
            }
            if reason is not None:
                ev_payload["reason"] = str(reason)
            if hint is not None:
                ev_payload["hint"] = str(hint)
            if step_id is not None:
                ev_payload["step_id"] = str(step_id)
            if capture_channel is not None:
                ev_payload["capture_channel"] = str(capture_channel)
            return self._enqueue_envelope("event", ev_payload, ts=ts)
        except Exception:
            return False

    def push_image(
        self,
        image: Any,
        *,
        tag: str = "snapshot",
        caption: str = "",
        severity: str = "info",
        mime: str = "image/jpeg",
        quality: int = 85,
        max_width: int = 0,
        is_bgr: bool = True,
        copy: bool = False,
        ts: float | None = None,
    ) -> bool:
        """推送关键诊断快照图（kind="image"），图像编码延迟到后台线程执行。"""
        try:
            if not self._enabled or self._stop.is_set() or not _is_supported_image_like(image):
                return False
            if time.monotonic() < self._circuit_open_until:
                with self._lock:
                    self._events_pushed += 1
                    self._events_dropped += 1
                return False

            img_ref = image
            if copy:
                copy_fn = getattr(image, "copy", None)
                if callable(copy_fn):
                    img_ref = copy_fn()

            task = _ImageEventTask(
                image=img_ref,
                tag=str(tag or "snapshot"),
                caption=str(caption or tag or "snapshot"),
                severity=str(severity or "info"),
                mime=str(mime or "image/jpeg"),
                quality=int(quality),
                max_width=int(max_width),
                is_bgr=bool(is_bgr),
                ts=time.time() if ts is None else float(ts),
            )
            with self._lock:
                self._events_pushed += 1
                if len(self._event_queue) == self._event_queue.maxlen:
                    self._events_dropped += 1
                self._event_queue.append(("image_task", task))
            self._wake.set()
            return True
        except Exception:
            return False

    push_snapshot = push_image

    def push_overlay(
        self,
        channel: str = "head",
        *,
        boxes: Sequence[Mapping[str, Any]] | None = None,
        points: Sequence[Mapping[str, Any]] | None = None,
        arrows: Sequence[Mapping[str, Any]] | None = None,
        hud_note: str | None = None,
        ts: float | None = None,
    ) -> bool:
        """推送归一化 Canvas 视觉叠加层（kind="overlay"，按通道覆盖式信箱）。"""
        try:
            if not self._enabled or self._stop.is_set():
                return False
            ch = sanitize_channel(channel, fallback="head")
            if time.monotonic() < self._circuit_open_until:
                with self._lock:
                    self._events_pushed += 1
                    self._events_dropped += 1
                return False
            payload: dict[str, Any] = {
                "channel": ch,
                "boxes": [dict(b) for b in (boxes or ())],
                "points": [dict(p) for p in (points or ())],
                "arrows": [dict(a) for a in (arrows or ())],
            }
            if hud_note is not None:
                payload["hud_note"] = str(hud_note)
            event_ts = time.time() if ts is None else float(ts)
            with self._lock:
                self._events_pushed += 1
                if ch in self._overlay_mailboxes:
                    self._events_dropped += 1
                self._overlay_mailboxes[ch] = (event_ts, payload)
            self._wake.set()
            return True
        except Exception:
            return False

    def _enqueue_envelope(
        self,
        kind: str,
        payload: dict[str, Any],
        *,
        ts: float | None = None,
    ) -> bool:
        if not self._enabled or self._stop.is_set():
            return False
        if time.monotonic() < self._circuit_open_until:
            with self._lock:
                self._events_pushed += 1
                self._events_dropped += 1
            return False
        event_ts = time.time() if ts is None else float(ts)
        with self._lock:
            self._events_pushed += 1
            if len(self._event_queue) == self._event_queue.maxlen:
                self._events_dropped += 1
            self._event_queue.append(("envelope", (kind, payload, event_ts)))
        self._wake.set()
        return True

    # ------------------------------------------------------------------
    # 后台低优先级守护线程与 HTTP/熔断发送引擎
    # ------------------------------------------------------------------

    def _worker_loop(self) -> None:
        _lower_current_thread_priority()
        while not self._stop.is_set():
            try:
                now_m = time.monotonic()
                if now_m < self._circuit_open_until:
                    self._idle.set()
                    wait_s = min(0.25, self._circuit_open_until - now_m)
                    self._wake.wait(timeout=max(0.01, wait_s))
                    self._wake.clear()
                    continue

                item = self._pop_next_work()
                if item is None:
                    self._idle.set()
                    self._wake.wait(timeout=0.25)
                    self._wake.clear()
                    continue

                self._idle.clear()
                kind, data = item
                if kind == "session":
                    self._send_session(data)
                elif kind == "envelope":
                    self._send_envelope(*data)
                elif kind == "image_task":
                    self._send_image_task(data)
                elif kind == "overlay":
                    self._send_overlay(*data)
                elif kind == "frame":
                    self._send_frame(data)
            except Exception as exc:
                self._record_failure(f"worker: {exc}")
        self._idle.set()
        self._close_conn()

    def _pop_next_work(self) -> tuple[str, Any] | None:
        with self._lock:
            # 1. 优先发送会话声明
            if self._pending_session is not None:
                sess = self._pending_session
                self._pending_session = None
                return ("session", sess)

            # 2. 其次发送步骤/事件/指标/诊断快照
            if self._event_queue:
                return self._event_queue.popleft()

            # 3. 其次发送最新叠加层
            if self._overlay_mailboxes:
                ch = next(iter(self._overlay_mailboxes))
                ov = self._overlay_mailboxes.pop(ch)
                return ("overlay", ov)

            # 4. 最后按轮询公平发送各视频通道最新帧（容量=1）
            while self._channel_order:
                ch = self._channel_order.popleft()
                slot = self._frame_mailboxes.pop(ch, None)
                if slot is not None:
                    return ("frame", slot)
            if self._frame_mailboxes:
                ch = next(iter(self._frame_mailboxes))
                slot = self._frame_mailboxes.pop(ch)
                return ("frame", slot)

            return None

    def _send_session(self, body: dict[str, Any]) -> None:
        raw = json_dumps_bytes(body)
        ok = self._http_post(API_LIVE_SESSION, raw, content_type="application/json; charset=utf-8")
        if ok:
            with self._lock:
                self._events_sent += 1

    def _send_envelope(self, kind: str, payload: dict[str, Any], event_ts: float) -> None:
        env = make_event_envelope(kind, payload, session_id=self._session_id, ts=event_ts)
        raw = json_dumps_bytes(env)
        ok = self._http_post(API_LIVE_EVENT, raw, content_type="application/json; charset=utf-8")
        if ok:
            with self._lock:
                self._events_sent += 1

    def _send_overlay(self, event_ts: float, payload: dict[str, Any]) -> None:
        self._send_envelope("overlay", payload, event_ts)

    def _send_image_task(self, task: _ImageEventTask) -> None:
        if isinstance(task.image, (bytes, bytearray, memoryview)):
            raw_img = bytes(task.image)
            mime = task.mime
        else:
            raw_img = encode_jpeg(
                task.image,
                quality=task.quality,
                max_width=task.max_width,
                is_bgr=task.is_bgr,
                backend=self._jpeg_backend,
            )
            mime = "image/jpeg"
        if not raw_img:
            return
        payload = {
            "tag": task.tag,
            "caption": task.caption,
            "severity": task.severity,
            "mime": mime,
            "data_b64": base64.b64encode(raw_img).decode("ascii"),
        }
        self._send_envelope("image", payload, task.ts)

    def _send_frame(self, slot: _FrameSlot) -> None:
        jpeg = encode_jpeg(
            slot.image,
            quality=slot.quality,
            max_width=slot.max_width,
            is_bgr=slot.is_bgr,
            backend=self._jpeg_backend,
        )
        if not jpeg or len(jpeg) > self._max_frame_bytes:
            return

        query: dict[str, str] = {"channel": slot.channel}
        if self._session_id:
            query["session_id"] = self._session_id
        if slot.fps is not None and slot.fps > 0:
            query["fps"] = f"{slot.fps:.2f}"
        path = f"{API_LIVE_FRAME}?{urllib.parse.urlencode(query)}"

        extra_headers: dict[str, str] = {}
        if slot.overlay is not None:
            try:
                ov = dict(slot.overlay)
                ov.setdefault("channel", slot.channel)
                extra_headers[HEADER_OVERLAY_JSON] = encode_overlay_header(ov, mode="base64")
            except Exception:
                pass

        ok = self._http_post(path, jpeg, content_type="image/jpeg", extra_headers=extra_headers)
        if ok:
            with self._lock:
                self._frames_sent += 1

    def _get_conn(self) -> http.client.HTTPConnection:
        if self._conn is None:
            if self._scheme == "https":
                self._conn = http.client.HTTPSConnection(
                    self._host, self._port, timeout=self._timeout
                )
            else:
                self._conn = http.client.HTTPConnection(
                    self._host, self._port, timeout=self._timeout
                )
        return self._conn

    def _close_conn(self) -> None:
        conn = self._conn
        self._conn = None
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

    def _http_post(
        self,
        api_path: str,
        body: bytes,
        *,
        content_type: str,
        extra_headers: Mapping[str, str] | None = None,
    ) -> bool:
        full_path = f"{self._base_path}{api_path}"
        headers = {
            "Content-Type": content_type,
            "Content-Length": str(len(body)),
            "Connection": "keep-alive",
            "User-Agent": "EmbodiedHubTelemetry/1.0",
        }
        if self._ingest_token:
            headers[HEADER_INGEST_TOKEN] = self._ingest_token
        if extra_headers:
            headers.update(extra_headers)

        # 允许 Keep-Alive 连接失效时即时重连一次
        for attempt in range(2):
            try:
                conn = self._get_conn()
                conn.request("POST", full_path, body=body, headers=headers)
                resp = conn.getresponse()
                resp.read()  # 必须排空响应体才能复用 Keep-Alive
                status = resp.status
                if 200 <= status < 300:
                    self._record_success()
                    return True
                # 4xx/5xx 视作服务端异常
                if status >= 500 or status == 429:
                    self._record_failure(f"HTTP {status}")
                    return False
                # 4xx（如鉴权或参数错误）不触发断连重试，但记入错误统计
                with self._lock:
                    self._http_errors += 1
                    self._last_error = f"HTTP {status}"
                return False
            except (http.client.RemoteDisconnected, BrokenPipeError, ConnectionResetError) as exc:
                self._close_conn()
                if attempt == 0:
                    continue
                self._record_failure(f"{type(exc).__name__}: {exc}")
                return False
            except Exception as exc:
                self._close_conn()
                self._record_failure(f"{type(exc).__name__}: {exc}")
                return False
        return False

    def _record_success(self) -> None:
        with self._lock:
            self._consecutive_failures = 0
            self._circuit_open_until = 0.0
            self._last_ok_ts = time.time()

    def _record_failure(self, err: str) -> None:
        now_m = time.monotonic()
        with self._lock:
            self._http_errors += 1
            self._consecutive_failures += 1
            self._last_error = str(err)[:200]
            if self._consecutive_failures >= self._failure_threshold:
                exp = self._consecutive_failures - self._failure_threshold
                backoff = min(self._backoff_max, self._backoff_base * (2 ** min(exp, 10)))
                self._circuit_open_until = now_m + backoff
                # 熔断时顺手清空积压帧，避免恢复后发送陈旧旧帧
                dropped_frames = len(self._frame_mailboxes)
                if dropped_frames:
                    self._frames_dropped += dropped_frames
                    self._frame_mailboxes.clear()
                    self._channel_order.clear()


__all__ = [
    "LiveTelemetryClient",
    "encode_jpeg",
]
