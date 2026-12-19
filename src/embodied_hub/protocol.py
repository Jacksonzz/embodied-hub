"""Embodied Hub — 全平台共享通信协议与数据契约。

本模块仅依赖 Python 标准库，兼容 Python 3.10 ~ 3.14（Windows / Linux / macOS），
供中控台后端（server）、推流客户端（telemetry）、
策略旁路分发器（tap）及各类仿真/真机信号源共同复用。
"""

from __future__ import annotations

import base64
import json
import math
import re
import secrets
import time
import urllib.parse
from datetime import datetime, timezone
from typing import Any, Mapping, Sequence

# ---------------------------------------------------------------------------
# 版本与网络默认参数
# ---------------------------------------------------------------------------

HUB_VERSION = "0.1.0"

DEFAULT_HUB_PORT = 8788
DEFAULT_TAP_PORT = 8601
DEFAULT_POLICY_UPSTREAM_PORT = 8600
DEFAULT_WLA_UPSTREAM_PORT = DEFAULT_POLICY_UPSTREAM_PORT  # 向后兼容别名

DEFAULT_FRAME_MAX_BYTES = 2 * 1024 * 1024  # 单帧 JPEG 上限 2 MiB
DEFAULT_IMAGE_MAX_BYTES = 4 * 1024 * 1024  # 诊断快照单张上限 4 MiB
DEFAULT_METRIC_HISTORY_LIMIT = 120
DEFAULT_EVENT_HISTORY_LIMIT = 500
DEFAULT_SNAPSHOT_LIMIT = 100
DEFAULT_SSE_HEARTBEAT_SECONDS = 15.0
DEFAULT_BRAIN_AUTO_SLEEP_SECONDS = 600
DEFAULT_MJPEG_BOUNDARY = "frame"

# ---------------------------------------------------------------------------
# HTTP 头名称
# ---------------------------------------------------------------------------

HEADER_OPERATOR_TOKEN = "X-Hub-Operator-Token"
HEADER_INGEST_TOKEN = "X-Hub-Ingest-Token"
HEADER_OVERLAY_JSON = "X-Overlay-Json"

# ---------------------------------------------------------------------------
# HTTP API 路径常量（严格对齐实施计划契约）
# ---------------------------------------------------------------------------

API_HEALTH = "/api/health"

API_LIVE_SESSION = "/api/live/session"
API_LIVE_FRAME = "/api/live/frame"
API_LIVE_EVENT = "/api/live/event"
API_LIVE_STATE = "/api/live/state"
API_LIVE_STREAM_MJPG = "/api/live/stream.mjpg"
API_LIVE_FRAME_JPG = "/api/live/frame.jpg"
API_LIVE_SNAPSHOT = "/api/live/snapshot"
API_LIVE_EVENTS_SSE = "/api/live/events"

API_BLACKBOX_SESSIONS = "/api/blackbox/sessions"
API_BLACKBOX_SESSION = "/api/blackbox/session"

API_SKILLS = "/api/skills"
API_CONTROL_UNLOCK = "/api/control/unlock"
API_CONTROL_RUN = "/api/control/run"
API_CONTROL_STOP = "/api/control/stop"
API_CONTROL_ESTOP = "/api/control/estop"

API_BRAIN_STATUS = "/api/brain/status"
API_BRAIN_START = "/api/brain/start"
API_BRAIN_STOP = "/api/brain/stop"
API_BRAIN_COMMAND = "/api/brain/command"
API_BRAIN_CHANNEL = "/api/brain/channel"

API_LEGACY_ARENA_RUNS = "/api/legacy/arena/runs"
API_LEGACY_ARENA_FRAME = "/api/legacy/arena/frame"
API_LEGACY_LOG_FILES = "/api/legacy/log/files"
API_LEGACY_LOG_PARSE = "/api/legacy/log/parse"

# ---------------------------------------------------------------------------
# 枚举集合
# ---------------------------------------------------------------------------

EVENT_KINDS: tuple[str, ...] = ("metric", "step", "event", "image", "overlay")
METRIC_LEVELS: tuple[str, ...] = ("ok", "warn", "error")
STEP_STATUSES: tuple[str, ...] = ("pending", "running", "done", "warn", "error")
EVENT_LEVELS: tuple[str, ...] = ("info", "warn", "error", "estop")
IMAGE_MIMES: tuple[str, ...] = ("image/jpeg", "image/png")
SSE_EVENT_TYPES: tuple[str, ...] = ("state_patch", "event", "brain", "scheduler")

SUPPORTED_OPENAI_MODELS: tuple[str, ...] = (
    "gpt-4o-mini",
    "gpt-4o",
    "gpt-4.1-mini",
    "gpt-4.1",
)

SUPPORTED_BRAIN_MODELS: tuple[str, ...] = (
    "gemini-2.5-flash-native-audio-preview",
    "gemini-3.8-live",
    "gemini-4-live",
    "gemini-robotics-er-2-streaming-preview",
)

_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_UNSAFE_CHARS_RE = re.compile(r"[^A-Za-z0-9._-]+")


class ProtocolValidationError(ValueError):
    """当输入载荷不满足 Embodied Hub 协议契约时抛出的校验异常。"""


# ---------------------------------------------------------------------------
# 时间、标识与安全辅助函数
# ---------------------------------------------------------------------------


def now_ts() -> float:
    """返回当前 Unix 秒级浮点时间戳。"""
    return time.time()


def now_iso(ts: float | None = None) -> str:
    """将时间戳格式化为 UTC ISO-8601 字符串。"""
    t = now_ts() if ts is None else float(ts)
    return datetime.fromtimestamp(t, tz=timezone.utc).isoformat(timespec="milliseconds")


def is_safe_id(value: Any) -> bool:
    """检查标识符是否安全（禁止路径穿越、斜杠、空串或超长字符）。"""
    if not isinstance(value, str):
        return False
    if not value or ".." in value or "/" in value or "\\" in value:
        return False
    return bool(_SAFE_ID_RE.match(value))


def sanitize_id(value: Any, fallback: str = "default", max_len: int = 64) -> str:
    """将任意输入清洗为安全标识符，适用于 session_id / channel / snapshot_id。"""
    if value is None:
        return fallback
    raw = str(value).strip()
    if not raw:
        return fallback
    cleaned = raw.replace("..", "_")
    cleaned = _UNSAFE_CHARS_RE.sub("_", cleaned).strip("._-")
    if not cleaned:
        return fallback
    cleaned = cleaned[:max_len]
    if not cleaned[0].isalnum():
        cleaned = f"x{cleaned}"[:max_len]
    return cleaned


def sanitize_channel(channel: Any, fallback: str = "head") -> str:
    """清洗视频通道名称。"""
    return sanitize_id(channel, fallback=fallback, max_len=48)


def generate_session_id(prefix: str = "sess") -> str:
    """生成可读、单调且文件名安全的会话 ID。"""
    safe_prefix = sanitize_id(prefix, fallback="sess", max_len=24)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    suffix = secrets.token_hex(3)
    return f"{safe_prefix}_{stamp}_{suffix}"


def clamp_norm(value: Any, default: float = 0.0) -> float:
    """将归一化坐标钳位到 [0.0, 1.0]，非有限数回退到 default。"""
    try:
        v = float(value)
    except (TypeError, ValueError):
        return default
    if not math.isfinite(v):
        return default
    if v < 0.0:
        return 0.0
    if v > 1.0:
        return 1.0
    return round(v, 5)


def _to_json_safe(obj: Any) -> Any:
    """递归转换为严格符合 RFC 8259 JSON 的安全对象（消除 NaN/Inf/numpy 标量等）。"""
    if obj is None or isinstance(obj, (bool, int, str)):
        return obj
    if isinstance(obj, float):
        return obj if math.isfinite(obj) else None
    if isinstance(obj, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(obj)).decode("ascii")
    if isinstance(obj, Mapping):
        return {str(k): _to_json_safe(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple, set)):
        return [_to_json_safe(item) for item in obj]
    # 兼容 numpy 标量或 ndarray（无需强制 import numpy）
    item_fn = getattr(obj, "item", None)
    if callable(item_fn):
        try:
            return _to_json_safe(item_fn())
        except Exception:
            pass
    tolist_fn = getattr(obj, "tolist", None)
    if callable(tolist_fn):
        try:
            return _to_json_safe(tolist_fn())
        except Exception:
            pass
    return str(obj)


def json_dumps(obj: Any) -> str:
    """将对象安全序列化为紧凑 UTF-8 JSON 字符串（保证无 NaN/Infinity）。"""
    safe = _to_json_safe(obj)
    return json.dumps(safe, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def json_dumps_bytes(obj: Any) -> bytes:
    """将对象安全序列化为 UTF-8 JSON 字节流。"""
    return json_dumps(obj).encode("utf-8")


# ---------------------------------------------------------------------------
# SSE / MJPEG / Header 编解码辅助函数
# ---------------------------------------------------------------------------


def format_sse_event(
    event_type: str,
    data: Any,
    event_id: str | None = None,
    retry_ms: int | None = None,
) -> bytes:
    """按 text/event-stream 规范编码单条 SSE 事件。"""
    lines: list[str] = []
    if event_id is not None:
        clean_id = str(event_id).replace("\r", "").replace("\n", "")
        lines.append(f"id: {clean_id}")
    if event_type:
        clean_type = str(event_type).replace("\r", "").replace("\n", "")
        lines.append(f"event: {clean_type}")
    if retry_ms is not None and retry_ms > 0:
        lines.append(f"retry: {int(retry_ms)}")
    payload_str = data if isinstance(data, str) else json_dumps(data)
    for line in payload_str.splitlines() or [""]:
        lines.append(f"data: {line}")
    return ("\n".join(lines) + "\n\n").encode("utf-8")


def format_sse_comment(text: str = "ping") -> bytes:
    """构造 SSE 保活心跳注释行（默认 `: ping\\n\\n`）。"""
    clean = str(text).replace("\r", " ").replace("\n", " ")
    return f": {clean}\n\n".encode("utf-8")


def format_mjpeg_part(
    jpeg_bytes: bytes,
    boundary: str = DEFAULT_MJPEG_BOUNDARY,
) -> bytes:
    """构造 multipart/x-mixed-replace 单帧 MJPEG 数据分片。"""
    header = (
        f"--{boundary}\r\n"
        f"Content-Type: image/jpeg\r\n"
        f"Content-Length: {len(jpeg_bytes)}\r\n\r\n"
    ).encode("ascii")
    return header + jpeg_bytes + b"\r\n"


def encode_overlay_header(overlay: Mapping[str, Any], mode: str = "base64") -> str:
    """将叠加框对象编码为 X-Overlay-Json 请求头值（支持 base64 或 url）。"""
    normalized = normalize_overlay_payload(overlay)
    raw = json_dumps_bytes(normalized)
    if mode == "url":
        return urllib.parse.quote(raw.decode("utf-8"), safe="")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def decode_overlay_header(header_value: str) -> dict[str, Any]:
    """解析 X-Overlay-Json 请求头（自动兼容 URL 编码、base64 / urlsafe-base64 与原生 JSON）。"""
    if not isinstance(header_value, str) or not header_value.strip():
        raise ProtocolValidationError("X-Overlay-Json 头为空")
    text = header_value.strip()

    # 1. 原生 JSON
    if text.startswith("{"):
        try:
            obj = json.loads(text)
            return normalize_overlay_payload(obj)
        except (json.JSONDecodeError, ProtocolValidationError):
            pass

    # 2. URL 编码 JSON
    unquoted = urllib.parse.unquote(text)
    if unquoted.startswith("{"):
        try:
            obj = json.loads(unquoted)
            return normalize_overlay_payload(obj)
        except (json.JSONDecodeError, ProtocolValidationError):
            pass

    # 3. Base64 / URL-safe Base64 JSON
    padded = text + "=" * (-len(text) % 4)
    for decoder in (base64.urlsafe_b64decode, base64.b64decode):
        try:
            decoded = decoder(padded.encode("ascii"))
            obj = json.loads(decoded.decode("utf-8"))
            return normalize_overlay_payload(obj)
        except Exception:
            continue

    raise ProtocolValidationError("无法解析 X-Overlay-Json 请求头")


# ---------------------------------------------------------------------------
# 协议载荷校验与规范化
# ---------------------------------------------------------------------------


def normalize_step_definition(item: Any, index: int = 0) -> dict[str, Any]:
    """规范化会话初始步骤定义 `{id, label, status?}`。"""
    if not isinstance(item, Mapping):
        raise ProtocolValidationError(f"steps[{index}] 必须为对象")
    step_id = sanitize_id(item.get("id") or item.get("step_id"), fallback=f"step_{index + 1}")
    label = str(item.get("label") or step_id).strip() or step_id
    status = str(item.get("status") or "pending").strip().lower()
    if status not in STEP_STATUSES:
        status = "pending"
    result: dict[str, Any] = {
        "id": step_id,
        "label": label,
        "status": status,
    }
    if item.get("detail") is not None:
        result["detail"] = str(item["detail"])
    return result


def normalize_session_payload(data: Any) -> dict[str, Any]:
    """校验并规范化 `POST /api/live/session` 请求体。"""
    if not isinstance(data, Mapping):
        raise ProtocolValidationError("session 请求体必须为 JSON 对象")

    raw_sid = data.get("session_id")
    session_id = sanitize_id(raw_sid, fallback="") if raw_sid else ""
    if not session_id:
        session_id = generate_session_id()

    task_name = str(data.get("task_name") or "未命名任务").strip() or "未命名任务"
    source = str(data.get("source") or "unknown").strip() or "unknown"

    raw_steps = data.get("steps")
    steps: list[dict[str, Any]] = []
    if raw_steps is not None:
        if not isinstance(raw_steps, Sequence) or isinstance(raw_steps, (str, bytes)):
            raise ProtocolValidationError("session.steps 必须为数组")
        for idx, step in enumerate(raw_steps):
            steps.append(normalize_step_definition(step, idx))

    raw_meta = data.get("meta")
    if raw_meta is None:
        meta: dict[str, Any] = {}
    elif isinstance(raw_meta, Mapping):
        meta = _to_json_safe(dict(raw_meta))
    else:
        raise ProtocolValidationError("session.meta 必须为对象")

    return {
        "session_id": session_id,
        "task_name": task_name,
        "source": source,
        "steps": steps,
        "meta": meta,
    }


def normalize_metric_item(item: Any, index: int = 0) -> dict[str, Any]:
    """校验并规范化单条动态指标 `{key, label, value, unit?, expect?, level}`。"""
    if not isinstance(item, Mapping):
        raise ProtocolValidationError(f"metric.items[{index}] 必须为对象")
    key = sanitize_id(item.get("key"), fallback="")
    if not key:
        raise ProtocolValidationError(f"metric.items[{index}] 缺少有效 key")
    label = str(item.get("label") or key).strip() or key
    raw_value = _to_json_safe(item.get("value"))
    level = str(item.get("level") or "ok").strip().lower()
    if level not in METRIC_LEVELS:
        level = "ok"
    result: dict[str, Any] = {
        "key": key,
        "label": label,
        "value": raw_value,
        "level": level,
    }
    if item.get("unit") is not None:
        result["unit"] = str(item["unit"])
    if item.get("expect") is not None:
        result["expect"] = str(item["expect"])
    return result


def normalize_metric_payload(payload: Any) -> dict[str, Any]:
    """校验并规范化 `kind="metric"` 载荷。"""
    if not isinstance(payload, Mapping):
        raise ProtocolValidationError("metric payload 必须为对象")
    raw_items = payload.get("items")
    if raw_items is None and "key" in payload:
        raw_items = [payload]
    if not isinstance(raw_items, Sequence) or isinstance(raw_items, (str, bytes)):
        raise ProtocolValidationError("metric.items 必须为数组")
    items = [normalize_metric_item(it, idx) for idx, it in enumerate(raw_items)]
    return {"items": items}


def normalize_step_payload(payload: Any) -> dict[str, Any]:
    """校验并规范化 `kind="step"` 载荷。"""
    if not isinstance(payload, Mapping):
        raise ProtocolValidationError("step payload 必须为对象")
    step_id = sanitize_id(payload.get("step_id") or payload.get("id"), fallback="")
    if not step_id:
        raise ProtocolValidationError("step payload 缺少 step_id")
    status = str(payload.get("status") or "running").strip().lower()
    if status not in STEP_STATUSES:
        raise ProtocolValidationError(f"不支持的 step status: {status}")
    result: dict[str, Any] = {
        "step_id": step_id,
        "status": status,
    }
    if payload.get("label") is not None:
        result["label"] = str(payload["label"])
    if payload.get("detail") is not None:
        result["detail"] = str(payload["detail"])
    return result


def normalize_event_payload(payload: Any) -> dict[str, Any]:
    """校验并规范化 `kind="event"` 载荷。"""
    if not isinstance(payload, Mapping):
        raise ProtocolValidationError("event payload 必须为对象")
    level = str(payload.get("level") or "info").strip().lower()
    if level not in EVENT_LEVELS:
        raise ProtocolValidationError(f"不支持的 event level: {level}")
    title = str(payload.get("title") or "").strip()
    if not title:
        raise ProtocolValidationError("event payload 缺少 title")
    result: dict[str, Any] = {
        "level": level,
        "title": title,
    }
    for field in ("reason", "hint", "step_id", "capture_channel"):
        val = payload.get(field)
        if val is not None and str(val).strip() != "":
            if field == "capture_channel":
                result[field] = sanitize_channel(val)
            elif field == "step_id":
                result[field] = sanitize_id(val)
            else:
                result[field] = str(val)
    return result


def normalize_image_payload(
    payload: Any,
    max_bytes: int = DEFAULT_IMAGE_MAX_BYTES,
) -> dict[str, Any]:
    """校验并规范化 `kind="image"` 诊断快照载荷。"""
    if not isinstance(payload, Mapping):
        raise ProtocolValidationError("image payload 必须为对象")
    data_b64 = payload.get("data_b64")
    if not isinstance(data_b64, str) or not data_b64.strip():
        raise ProtocolValidationError("image payload 缺少 data_b64")
    clean_b64 = data_b64.strip()
    if clean_b64.startswith("data:") and "," in clean_b64:
        clean_b64 = clean_b64.split(",", 1)[1].strip()
    try:
        raw_bytes = base64.b64decode(clean_b64, validate=True)
    except Exception as exc:
        raise ProtocolValidationError(f"image.data_b64 不是有效 base64: {exc}") from exc
    if not raw_bytes:
        raise ProtocolValidationError("image.data_b64 解码为空")
    if len(raw_bytes) > max_bytes:
        raise ProtocolValidationError(
            f"image 大小超出上限 ({len(raw_bytes)} > {max_bytes} bytes)"
        )

    mime = str(payload.get("mime") or "image/jpeg").strip().lower()
    if mime not in IMAGE_MIMES:
        raise ProtocolValidationError(f"不支持的 image mime: {mime}")

    severity = str(payload.get("severity") or "info").strip().lower()
    if severity not in EVENT_LEVELS:
        severity = "info"

    tag = sanitize_id(payload.get("tag"), fallback="snapshot", max_len=48)
    caption = str(payload.get("caption") or tag).strip() or tag

    return {
        "tag": tag,
        "caption": caption,
        "severity": severity,
        "mime": mime,
        "data_b64": clean_b64,
    }


def normalize_overlay_payload(payload: Any) -> dict[str, Any]:
    """校验并规范化 `kind="overlay"` 载荷（坐标统一钳位到 0.0~1.0 归一化比例）。"""
    if not isinstance(payload, Mapping):
        raise ProtocolValidationError("overlay payload 必须为对象")

    channel = sanitize_channel(payload.get("channel"), fallback="head")
    boxes: list[dict[str, Any]] = []
    for raw_box in payload.get("boxes") or ():
        if not isinstance(raw_box, Mapping):
            continue
        box: dict[str, Any] = {
            "x": clamp_norm(raw_box.get("x")),
            "y": clamp_norm(raw_box.get("y")),
            "w": clamp_norm(raw_box.get("w")),
            "h": clamp_norm(raw_box.get("h")),
            "label": str(raw_box.get("label") or ""),
        }
        if raw_box.get("color"):
            box["color"] = str(raw_box["color"])
        boxes.append(box)

    points: list[dict[str, Any]] = []
    for raw_pt in payload.get("points") or ():
        if not isinstance(raw_pt, Mapping):
            continue
        pt: dict[str, Any] = {
            "x": clamp_norm(raw_pt.get("x")),
            "y": clamp_norm(raw_pt.get("y")),
            "label": str(raw_pt.get("label") or ""),
        }
        if raw_pt.get("color"):
            pt["color"] = str(raw_pt["color"])
        points.append(pt)

    arrows: list[dict[str, Any]] = []
    for raw_ar in payload.get("arrows") or ():
        if not isinstance(raw_ar, Mapping):
            continue
        ar: dict[str, Any] = {
            "x1": clamp_norm(raw_ar.get("x1")),
            "y1": clamp_norm(raw_ar.get("y1")),
            "x2": clamp_norm(raw_ar.get("x2")),
            "y2": clamp_norm(raw_ar.get("y2")),
        }
        if raw_ar.get("label"):
            ar["label"] = str(raw_ar["label"])
        if raw_ar.get("color"):
            ar["color"] = str(raw_ar["color"])
        arrows.append(ar)

    result: dict[str, Any] = {
        "channel": channel,
        "boxes": boxes,
        "points": points,
        "arrows": arrows,
    }
    if payload.get("hud_note") is not None:
        result["hud_note"] = str(payload["hud_note"])
    return result


def normalize_live_event_envelope(data: Any) -> dict[str, Any]:
    """校验并规范化 `POST /api/live/event` 顶层信封。"""
    if not isinstance(data, Mapping):
        raise ProtocolValidationError("event 信封必须为 JSON 对象")

    kind = str(data.get("kind") or "").strip().lower()
    if kind not in EVENT_KINDS:
        raise ProtocolValidationError(f"不支持的 kind: {kind!r}，允许值: {EVENT_KINDS}")

    raw_payload = data.get("payload")
    if kind == "metric":
        payload = normalize_metric_payload(raw_payload)
    elif kind == "step":
        payload = normalize_step_payload(raw_payload)
    elif kind == "event":
        payload = normalize_event_payload(raw_payload)
    elif kind == "image":
        payload = normalize_image_payload(raw_payload)
    else:
        payload = normalize_overlay_payload(raw_payload)

    raw_ts = data.get("ts")
    if raw_ts is None:
        ts = now_ts()
    else:
        try:
            ts = float(raw_ts)
            if not math.isfinite(ts):
                ts = now_ts()
        except (TypeError, ValueError):
            ts = now_ts()

    envelope: dict[str, Any] = {
        "kind": kind,
        "ts": ts,
        "payload": payload,
    }
    if data.get("session_id"):
        envelope["session_id"] = sanitize_id(data["session_id"])
    return envelope


# ---------------------------------------------------------------------------
# 客户端便捷构造函数
# ---------------------------------------------------------------------------


def make_session_body(
    task_name: str,
    source: str,
    *,
    session_id: str | None = None,
    steps: Sequence[Mapping[str, Any]] | None = None,
    meta: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """构造规范的 `POST /api/live/session` 请求体。"""
    body: dict[str, Any] = {
        "task_name": task_name,
        "source": source,
    }
    if session_id:
        body["session_id"] = session_id
    if steps is not None:
        body["steps"] = list(steps)
    if meta is not None:
        body["meta"] = dict(meta)
    return normalize_session_payload(body)


def make_event_envelope(
    kind: str,
    payload: Mapping[str, Any],
    *,
    session_id: str | None = None,
    ts: float | None = None,
) -> dict[str, Any]:
    """构造规范的 `POST /api/live/event` 请求体。"""
    raw: dict[str, Any] = {
        "kind": kind,
        "ts": now_ts() if ts is None else ts,
        "payload": dict(payload),
    }
    if session_id:
        raw["session_id"] = session_id
    return normalize_live_event_envelope(raw)


def make_metric_item(
    key: str,
    label: str,
    value: Any,
    *,
    unit: str = "",
    expect: str = "",
    level: str = "ok",
) -> dict[str, Any]:
    """构造单条动态指标项。"""
    item: dict[str, Any] = {
        "key": key,
        "label": label,
        "value": value,
        "level": level,
    }
    if unit:
        item["unit"] = unit
    if expect:
        item["expect"] = expect
    return normalize_metric_item(item)


def make_overlay_box(
    x: float,
    y: float,
    w: float,
    h: float,
    *,
    label: str = "",
    color: str = "#ff4d4f",
) -> dict[str, Any]:
    """构造归一化叠加框（0.0 ~ 1.0）。"""
    return {
        "x": clamp_norm(x),
        "y": clamp_norm(y),
        "w": clamp_norm(w),
        "h": clamp_norm(h),
        "label": str(label),
        "color": str(color),
    }


def make_overlay_point(
    x: float,
    y: float,
    *,
    label: str = "",
    color: str = "#52c41a",
) -> dict[str, Any]:
    """构造归一化叠加目标点（0.0 ~ 1.0）。"""
    return {
        "x": clamp_norm(x),
        "y": clamp_norm(y),
        "label": str(label),
        "color": str(color),
    }


def make_overlay_arrow(
    x1: float,
    y1: float,
    x2: float,
    y2: float,
    *,
    label: str = "",
    color: str = "#38bdf8",
) -> dict[str, Any]:
    """构造归一化叠加微调箭头（0.0 ~ 1.0）。"""
    out: dict[str, Any] = {
        "x1": clamp_norm(x1),
        "y1": clamp_norm(y1),
        "x2": clamp_norm(x2),
        "y2": clamp_norm(y2),
        "color": str(color),
    }
    if label:
        out["label"] = str(label)
    return out


__all__ = [
    "HUB_VERSION",
    "DEFAULT_HUB_PORT",
    "DEFAULT_POLICY_UPSTREAM_PORT",
    "DEFAULT_TAP_PORT",
    "DEFAULT_WLA_UPSTREAM_PORT",
    "SUPPORTED_OPENAI_MODELS",
    "SUPPORTED_BRAIN_MODELS",
    "DEFAULT_FRAME_MAX_BYTES",
    "DEFAULT_IMAGE_MAX_BYTES",
    "DEFAULT_METRIC_HISTORY_LIMIT",
    "DEFAULT_EVENT_HISTORY_LIMIT",
    "DEFAULT_SNAPSHOT_LIMIT",
    "DEFAULT_SSE_HEARTBEAT_SECONDS",
    "DEFAULT_BRAIN_AUTO_SLEEP_SECONDS",
    "DEFAULT_MJPEG_BOUNDARY",
    "HEADER_OPERATOR_TOKEN",
    "HEADER_INGEST_TOKEN",
    "HEADER_OVERLAY_JSON",
    "API_HEALTH",
    "API_LIVE_SESSION",
    "API_LIVE_FRAME",
    "API_LIVE_EVENT",
    "API_LIVE_STATE",
    "API_LIVE_STREAM_MJPG",
    "API_LIVE_FRAME_JPG",
    "API_LIVE_SNAPSHOT",
    "API_LIVE_EVENTS_SSE",
    "API_BLACKBOX_SESSIONS",
    "API_BLACKBOX_SESSION",
    "API_SKILLS",
    "API_CONTROL_UNLOCK",
    "API_CONTROL_RUN",
    "API_CONTROL_STOP",
    "API_CONTROL_ESTOP",
    "API_BRAIN_STATUS",
    "API_BRAIN_START",
    "API_BRAIN_STOP",
    "API_BRAIN_COMMAND",
    "API_BRAIN_CHANNEL",
    "API_LEGACY_ARENA_RUNS",
    "API_LEGACY_ARENA_FRAME",
    "API_LEGACY_LOG_FILES",
    "API_LEGACY_LOG_PARSE",
    "EVENT_KINDS",
    "METRIC_LEVELS",
    "STEP_STATUSES",
    "EVENT_LEVELS",
    "IMAGE_MIMES",
    "SSE_EVENT_TYPES",
    "SUPPORTED_BRAIN_MODELS",
    "ProtocolValidationError",
    "now_ts",
    "now_iso",
    "is_safe_id",
    "sanitize_id",
    "sanitize_channel",
    "generate_session_id",
    "clamp_norm",
    "json_dumps",
    "json_dumps_bytes",
    "format_sse_event",
    "format_sse_comment",
    "format_mjpeg_part",
    "encode_overlay_header",
    "decode_overlay_header",
    "normalize_step_definition",
    "normalize_session_payload",
    "normalize_metric_item",
    "normalize_metric_payload",
    "normalize_step_payload",
    "normalize_event_payload",
    "normalize_image_payload",
    "normalize_overlay_payload",
    "normalize_live_event_envelope",
    "make_session_body",
    "make_event_envelope",
    "make_metric_item",
    "make_overlay_box",
    "make_overlay_point",
    "make_overlay_arrow",
]
