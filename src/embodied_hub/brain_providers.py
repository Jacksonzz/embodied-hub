"""Embodied Hub 视觉大脑多 Provider 策略层（纯 Python 标准库，零新增第三方依赖）。

支持多种可热切换的运行模式：
- ``openai``               : OpenAI 官方 API（或任意 OpenAI 兼容云端网关，支持视觉 SSE + 结构化工具 + Whisper ASR）
- ``gemini_live``          : Google Gemini Live v1beta 全双工语音 + 视觉 + 多工具
- ``local_openai``         : 本地 OpenAI 兼容视觉服务（vLLM / Ollama / LM Studio，直连绕过代理；兼容别名 ``local_ov25_openai``）
- ``local_streaming``      : 本地高帧率连续盯屏主动告警服务（支持 `<silence>` 门控；兼容别名 ``local_ov25_streaming``）
- ``auto``                 : 自动择优（1.5s 探测本地端点 -> 可用走本地 -> 否则依次回退 OpenAI / Gemini Live）

安全设计铁律：
1. 直连本地/局域网端点显式绕过系统代理；云端 OpenAI 端点支持 `HTTPS_PROXY`/`HTTP_PROXY` 隧道与 Bearer Token；
2. 急停关键词（``急停/立刻停/马上停/停下/别动/estop/emergency stop``）走 ``<5ms`` 同步直通拦截，绝不等待大模型；
3. 本地小模型 Provider 严格移除 ``confirm_hardware`` 与 ``real_*`` 真机技能，杜绝越权幻觉；
4. OpenAI ``json_schema`` 强制限定 ``maxItems<=1(巡检)/2(指令)`` 与 ``max_tokens<=128``，防止循环截断；
5. ``ov-streaming`` 严格按协议传入 ``timestamp_sec``，并在停止/异常时 close + DELETE 防槽位泄漏。
"""
from __future__ import annotations

from array import array
import base64
from collections import deque
import http.client
from io import BytesIO
import json
import math
import os
import re
import sys
import threading
import time
from typing import Any, Callable
from urllib.parse import urlsplit
import uuid
import wave

try:
    from embodied_hub.state import Problem
except ImportError:
    from state import Problem  # type: ignore[no-redef]


SUPPORTED_PROVIDERS: tuple[str, ...] = (
    "openai",
    "gemini_live",
    "local_openai",
    "local_streaming",
    "local_ov25_openai",
    "local_ov25_streaming",
    "auto",
)
OPENAI_DEFAULT_BASE_URL = "https://api.openai.com/v1"
OPENAI_DEFAULT_MODEL = "gpt-4o-mini"
OPENAI_BRAIN_MODELS: tuple[str, ...] = (
    "gpt-4o-mini",
    "gpt-4o",
    "gpt-4.1-mini",
    "gpt-4.1",
)
OPENAI_DEFAULT_ASR_MODEL = "whisper-1"

LOCAL_DEFAULT_MODEL = "llava-ov-2.5-9b-fp8"
LOCAL_BRAIN_MODELS: tuple[str, ...] = (LOCAL_DEFAULT_MODEL,)


def is_local_openai_provider(provider: str) -> bool:
    return provider in ("local_openai", "local_ov25_openai")


def is_local_streaming_provider(provider: str) -> bool:
    return provider in ("local_streaming", "local_ov25_streaming")


def is_local_provider(provider: str) -> bool:
    return is_local_openai_provider(provider) or is_local_streaming_provider(provider)

# 评估报告 7.1 强约束：限长防循环 + 连续失败降级阈值 + 本地流式 VAD 默认参数
LOCAL_WATCH_MAX_ITEMS = 1
LOCAL_WATCH_MAX_TOKENS = 96
LOCAL_COMMAND_MAX_ITEMS = 2
LOCAL_COMMAND_MAX_TOKENS = 128
DEFAULT_PROBE_TIMEOUT_S = 1.5
MAX_CONSECUTIVE_LOCAL_FAILURES = 3
DEFAULT_VAD_SILENCE_MS = 550
DEFAULT_VAD_MIN_SPEECH_MS = 120
DEFAULT_VAD_PRE_ROLL_MS = 240
DEFAULT_VAD_TAIL_KEEP_MS = 160
DEFAULT_VAD_MAX_UTTERANCE_MS = 12000
DEFAULT_VAD_RMS_THRESHOLD = 0.012

# 安全强约束：本地 <5ms 急停关键词硬直通正则
FAST_ESTOP_RE = re.compile(
    r"(急停|立刻停|马上停|停下|别动|紧急停止|\bestop\b|e-stop|emergency\s+stop)",
    re.IGNORECASE,
)

# 本地 9B Provider 允许开放的工具白名单（严禁任何真机硬件确认字段与真机技能）
LOCAL_WATCH_TOOL_NAMES: tuple[str, ...] = (
    "report_visual_state",
    "nudge_xy",
    "nudge_z",
    "adjust_tilt",
    "switch_phase",
    "estop",
)
LOCAL_COMMAND_TOOL_NAMES: tuple[str, ...] = LOCAL_WATCH_TOOL_NAMES + (
    "list_skills",
    "run_skill",
    "stop_skill",
    "ui_action",
)


def is_fast_estop_text(text: str) -> bool:
    """判断指令是否命中最高优先级本地急停关键词（<1ms 纯内存正则）。"""
    return bool(FAST_ESTOP_RE.search(str(text or "")))


def validate_local_base_url(url: str | None, *, field_name: str = "local_base_url") -> str | None:
    """校验并规范化本地推理服务 HTTP(S) 基址，拒绝非法 scheme。"""
    if url is None:
        return None
    clean = str(url).strip().rstrip("/")
    if not clean:
        return None
    parsed = urlsplit(clean)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise Problem(400, f"非法 {field_name}（仅支持 http:// 或 https:// 地址）: {url!r}")
    return clean


def _build_api_path(prefix: str, suffix: str) -> str:
    """智能拼接基础路径与 API 后缀，避免 `/v1/v1/...` 重复。"""
    clean_prefix = (prefix or "").rstrip("/")
    clean_suffix = suffix if suffix.startswith("/") else f"/{suffix}"
    if clean_prefix.endswith("/v1") and clean_suffix.startswith("/v1/"):
        clean_suffix = clean_suffix[3:]
    return f"{clean_prefix}{clean_suffix}"


def _resolve_proxy_for_url(base_url: str) -> str | None:
    parsed = urlsplit(base_url)
    host = (parsed.hostname or "").lower()
    if host in ("localhost", "127.0.0.1", "::1"):
        return None
    if parsed.scheme == "https":
        return os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy") or os.environ.get("HTTP_PROXY") or os.environ.get("http_proxy") or None
    return os.environ.get("HTTP_PROXY") or os.environ.get("http_proxy") or None


def _open_http_connection(
    base_url: str,
    timeout: float,
    *,
    use_proxy: bool = False,
) -> tuple[http.client.HTTPConnection, str]:
    """建立 HTTP(S) 连接：本地默认直连绕过代理；云端可选自动走 HTTP(S) 代理隧道。"""
    parsed = urlsplit(base_url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    prefix = parsed.path.rstrip("/")

    proxy_url = _resolve_proxy_for_url(base_url) if use_proxy else None
    if proxy_url:
        p = urlsplit(proxy_url if "://" in proxy_url else f"http://{proxy_url}")
        if p.hostname:
            p_port = p.port or (443 if p.scheme == "https" else 8080)
            if parsed.scheme == "https":
                conn: http.client.HTTPConnection = http.client.HTTPSConnection(p.hostname, p_port, timeout=timeout)
                conn.set_tunnel(host, port)
                return conn, prefix
            conn = http.client.HTTPConnection(p.hostname, p_port, timeout=timeout)
            return conn, f"{parsed.scheme}://{parsed.netloc}{prefix}"

    if parsed.scheme == "https":
        conn = http.client.HTTPSConnection(host, port, timeout=timeout)
    else:
        conn = http.client.HTTPConnection(host, port, timeout=timeout)
    return conn, prefix


def _open_direct_connection(base_url: str, timeout: float) -> tuple[http.client.HTTPConnection, str]:
    """直连目标主机，绝不走环境变量 HTTP_PROXY/HTTPS_PROXY（防止代理劫持内网/本机请求）。"""
    return _open_http_connection(base_url, timeout=timeout, use_proxy=False)


def _http_json_direct(
    base_url: str,
    method: str,
    path: str,
    *,
    body: dict[str, Any] | None = None,
    timeout: float = 5.0,
    api_key: str | None = None,
    use_proxy: bool = False,
) -> tuple[int, dict[str, Any], float]:
    """纯标准库 JSON 请求，返回 (status_code, json_obj, elapsed_ms)。"""
    t0 = time.monotonic()
    conn, prefix = _open_http_connection(base_url, timeout=timeout, use_proxy=use_proxy)
    headers = {"Accept": "application/json", "Connection": "close"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    raw_body: bytes | None = None
    if body is not None:
        raw_body = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    try:
        conn.request(method, _build_api_path(prefix, path), body=raw_body, headers=headers)
        resp = conn.getresponse()
        raw = resp.read(2 * 1024 * 1024)
        elapsed_ms = round((time.monotonic() - t0) * 1000.0, 1)
        try:
            parsed = json.loads(raw.decode("utf-8", errors="replace")) if raw else {}
        except ValueError:
            parsed = {"raw": raw.decode("utf-8", errors="replace")[:300]}
        if not isinstance(parsed, dict):
            parsed = {"data": parsed}
        return resp.status, parsed, elapsed_ms
    finally:
        conn.close()


def probe_local_endpoint(
    base_url: str,
    *,
    provider_kind: str = "local_ov25_openai",
    timeout: float = DEFAULT_PROBE_TIMEOUT_S,
    api_key: str | None = None,
    use_proxy: bool = False,
) -> dict[str, Any]:
    """以短超时（默认 1.5s）探测 OpenAI 兼容或本地流式推理端点是否在线并返回模型列表。"""
    clean = validate_local_base_url(base_url)
    if not clean:
        return {"ok": False, "latency_ms": None, "models": [], "primary_model": None, "error": "未配置推理端点 URL"}

    # 1. 优先探测标准 OpenAI /v1/models
    try:
        status, data, ms = _http_json_direct(
            clean,
            "GET",
            "/v1/models",
            timeout=timeout,
            api_key=api_key,
            use_proxy=use_proxy,
        )
        if 200 <= status < 300:
            items = data.get("data") if isinstance(data.get("data"), list) else []
            models = [str(m.get("id")) for m in items if isinstance(m, dict) and m.get("id")]
            return {
                "ok": True,
                "latency_ms": ms,
                "models": models,
                "primary_model": models[0] if models else None,
                "error": None,
            }
        # ov-streaming 端口可能无 /v1/models，仅提供 /health
        if is_local_streaming_provider(provider_kind) and status == 404:
            st2, data2, ms2 = _http_json_direct(clean, "GET", "/health", timeout=timeout)
            if 200 <= st2 < 300:
                return {
                    "ok": True,
                    "latency_ms": ms2,
                    "models": [LOCAL_DEFAULT_MODEL],
                    "primary_model": str(data2.get("model") or LOCAL_DEFAULT_MODEL),
                    "error": None,
                }
        return {
            "ok": False,
            "latency_ms": ms,
            "models": [],
            "primary_model": None,
            "error": f"端点返回 HTTP {status}",
        }
    except Exception as exc:
        return {
            "ok": False,
            "latency_ms": None,
            "models": [],
            "primary_model": None,
            "error": f"{type(exc).__name__}: {exc}",
        }


def probe_local_asr(
    asr_base_url: str,
    *,
    timeout: float = DEFAULT_PROBE_TIMEOUT_S,
) -> dict[str, Any]:
    """直连探测本地 ASR 服务（优先 GET /health，404 时回退 /v1/models），显式绕过代理。"""
    clean = validate_local_base_url(asr_base_url, field_name="local_asr_url")
    if not clean:
        return {"ok": False, "latency_ms": None, "detail": None, "error": "未配置 LOCAL_ASR_URL"}
    try:
        status, data, ms = _http_json_direct(clean, "GET", "/health", timeout=timeout)
        if 200 <= status < 300:
            return {"ok": True, "latency_ms": ms, "detail": data, "error": None}
        if status == 404:
            st2, data2, ms2 = _http_json_direct(clean, "GET", "/v1/models", timeout=timeout)
            if 200 <= st2 < 300:
                return {"ok": True, "latency_ms": ms2, "detail": data2, "error": None}
        return {"ok": False, "latency_ms": ms, "detail": data, "error": f"ASR 端点返回 HTTP {status}"}
    except Exception as exc:
        return {"ok": False, "latency_ms": None, "detail": None, "error": f"{type(exc).__name__}: {exc}"}


# ---------------------------------------------------------------------------
# 1. OpenAI xgrammar 受限 JSON Schema 构建与稳健解析（防循环截断 & 防真机越权）
# ---------------------------------------------------------------------------

def build_local_response_schema(
    *,
    mode: str = "watch",
    safe_skill_ids: list[str] | None = None,
) -> dict[str, Any]:
    """构造严格限长、无真机越权字段的 OpenAI json_schema。"""
    is_watch = (mode == "watch")
    tool_enum = list(LOCAL_WATCH_TOOL_NAMES if is_watch else LOCAL_COMMAND_TOOL_NAMES)
    max_items = LOCAL_WATCH_MAX_ITEMS if is_watch else LOCAL_COMMAND_MAX_ITEMS

    # 仅允许非真机安全技能 ID（彻底剔除 real_* / hw_*）
    clean_skills = [
        sid for sid in (safe_skill_ids or [])
        if isinstance(sid, str) and sid and not sid.startswith(("real_", "hw_"))
    ]

    args_props: dict[str, Any] = {
        "cup_visible": {"type": "boolean"},
        "pitcher_visible": {"type": "boolean"},
        "alignment_note": {"type": "string", "maxLength": 60},
        "milk_pouring": {"type": "boolean"},
        "foam_heart_visible": {"type": "boolean"},
        "dx_mm": {"type": "number", "minimum": -10, "maximum": 10, "description": "前后(mm)：往前正(+)，往后负(-)"},
        "dy_mm": {"type": "number", "minimum": -10, "maximum": 10, "description": "左右(mm)：往左正(+)，往右负(-)"},
        "dz_mm": {"type": "number", "minimum": -10, "maximum": 10, "description": "高度(mm)：抬高正(+)，压低负(-)"},
        "delta_deg": {"type": "number", "minimum": -5, "maximum": 5, "description": "倾角(度)：加大倾倒负(-)，回正正(+)"},
        "phase": {"type": "string", "enum": ["align", "blend", "heart", "fast_cut", "hold", "resume"]},
        "reason": {"type": "string", "maxLength": 60},
    }
    if not is_watch:
        skill_schema: dict[str, Any] = {"type": "string", "maxLength": 48}
        if clean_skills:
            skill_schema = {"type": "string", "enum": clean_skills}
        args_props.update({
            "skill_id": skill_schema,
            "pattern": {"type": "string", "maxLength": 32},
            "slowmo": {"type": "number", "minimum": 0.5, "maximum": 4.0},
            "duration": {"type": "integer", "minimum": 10, "maximum": 300},
            "fps": {"type": "number", "minimum": 1, "maximum": 20},
            "cup_dy_mm": {"type": "number", "minimum": -20, "maximum": 20},
            "action": {
                "type": "string",
                "enum": [
                    "set_mode",
                    "switch_view",
                    "switch_rail_tab",
                    "focus_channel",
                    "set_theme",
                    "reset_delta",
                    "refresh_streams",
                    "toggle_hud",
                    "set_brain_channel",
                ],
            },
            "target": {"type": "string", "maxLength": 40},
        })

    return {
        "name": "hub_brain_reply_watch" if is_watch else "hub_brain_reply_command",
        "strict": False,
        "schema": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "speech": {
                    "type": "string",
                    "description": "1句简短中文播报（不超过45字）",
                    "maxLength": 80,
                },
                "tool_calls": {
                    "type": "array",
                    "maxItems": max_items,
                    "items": {
                        "type": "object",
                        "additionalProperties": False,
                        "properties": {
                            "name": {"type": "string", "enum": tool_enum},
                            "args": {
                                "type": "object",
                                "properties": args_props,
                            },
                        },
                        "required": ["name", "args"],
                    },
                },
            },
            "required": ["speech", "tool_calls"],
        },
    }


def parse_local_structured_reply(raw_text: str, *, max_tools: int = 2) -> tuple[str, list[dict[str, Any]]]:
    """解析本地 9B 返回的结构化 JSON（容错围栏/轻度截断，强制截断 tool_calls 长度与剥离 confirm_hardware）。"""
    text = (raw_text or "").strip()
    if not text:
        return "", []

    # 剥离偶发 ```json ... ``` 围栏
    if text.startswith("```"):
        lines = text.splitlines()
        if lines and lines[0].startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        text = "\n".join(lines).strip()

    obj: dict[str, Any] | None = None
    try:
        cand = json.loads(text)
        if isinstance(cand, dict):
            obj = cand
    except ValueError:
        # 尝试截取最外层 {...}
        start = text.find("{")
        end = text.rfind("}")
        if start >= 0 and end > start:
            try:
                cand = json.loads(text[start:end + 1])
                if isinstance(cand, dict):
                    obj = cand
            except ValueError:
                obj = None

    if obj is None:
        # 兜底：若被截断仍尝试正则捞出 speech 字段，否则直接将短文本作为中文播报
        m = re.search(r'"speech"\s*:\s*"([^"\\]*(?:\\.[^"\\]*)*)"', text)
        if m:
            try:
                return json.loads(f'"{m.group(1)}"').strip()[:200], []
            except ValueError:
                return m.group(1).strip()[:200], []
        return text[:200], []

    speech = str(obj.get("speech") or obj.get("text") or "").strip()[:300]
    raw_calls = obj.get("tool_calls")
    calls: list[dict[str, Any]] = []
    if isinstance(raw_calls, list):
        for item in raw_calls[:max(0, int(max_tools))]:
            if not isinstance(item, dict):
                continue
            name = str(item.get("name") or "").strip()
            if not name:
                continue
            args = dict(item.get("args") or {}) if isinstance(item.get("args"), dict) else {}
            # 铁血安全锁：本地模型永远无权置位 confirm_hardware=True
            if "confirm_hardware" in args:
                args["confirm_hardware"] = False
            calls.append({"name": name, "args": args})
    return speech, calls


# ---------------------------------------------------------------------------
# 1.5 本地 9B 确定性 6 方向符号防反转护栏（左+dy / 右-dy / 前+dx / 后-dx / 高+dz / 低-dz）
# ---------------------------------------------------------------------------

_NEG_LOOKBEHIND = r"(?<!不)(?<!不要)(?<!别)(?<!勿)(?<!非)(?<!莫)"
_DIR_X_POS_RE = re.compile(_NEG_LOOKBEHIND + r"(往前|向前|前移|偏前|朝前|前进|靠前|前推|往前面|向前面)")
_DIR_X_NEG_RE = re.compile(_NEG_LOOKBEHIND + r"(往后|向后|后移|偏后|朝后|后退|退后|回撤|往回|往后面|向后面)")
_DIR_Y_POS_RE = re.compile(_NEG_LOOKBEHIND + r"(往左|向左|左移|偏左|朝左|左偏|向左侧|往左侧|左边移)")
_DIR_Y_NEG_RE = re.compile(_NEG_LOOKBEHIND + r"(往右|向右|右移|偏右|朝右|右偏|向右侧|往右侧|右边移)")
_DIR_Z_POS_RE = re.compile(_NEG_LOOKBEHIND + r"(抬高|上移|往上|向上|升高|拉高|抬起|高一点|高些)")
_DIR_Z_NEG_RE = re.compile(_NEG_LOOKBEHIND + r"(压低|下移|往下|向下|降低|放低|压下|下压|低一点|低些)")
_DIR_TILT_NEG_RE = re.compile(_NEG_LOOKBEHIND + r"(加大倾|多倾|倾深|多倒|倾角加大|再倾|深倾)")
_DIR_TILT_POS_RE = re.compile(_NEG_LOOKBEHIND + r"(回正|减少倾|减小倾|少倾|收腕|抬腕|回腕)")


def _expected_axis_sign(text: str, pos_re: re.Pattern[str], neg_re: re.Pattern[str]) -> int:
    """若指令对某轴仅含单一明确方向返回 +1 或 -1；未提及或同时出现正反词则返回 0。"""
    has_pos = bool(pos_re.search(text))
    has_neg = bool(neg_re.search(text))
    if has_pos and not has_neg:
        return 1
    if has_neg and not has_pos:
        return -1
    return 0


def enforce_local_direction_sign_guard(
    command_text: str,
    tool_name: str,
    args: dict[str, Any],
) -> tuple[dict[str, Any], str | None]:
    """针对本地 9B 明确单方向中文指令执行确定性符号防反转兜底（杜绝左右/前后/高低反向冲撞）。"""
    clean = str(command_text or "").strip()
    if not clean or not isinstance(args, dict):
        return dict(args or {}), None

    fixed = dict(args)
    notes: list[str] = []

    if tool_name == "nudge_xy":
        want_x = _expected_axis_sign(clean, _DIR_X_POS_RE, _DIR_X_NEG_RE)
        want_y = _expected_axis_sign(clean, _DIR_Y_POS_RE, _DIR_Y_NEG_RE)
        try:
            dx = float(fixed.get("dx_mm", 0.0) or 0.0)
        except (TypeError, ValueError):
            dx = 0.0
        try:
            dy = float(fixed.get("dy_mm", 0.0) or 0.0)
        except (TypeError, ValueError):
            dy = 0.0

        # 单轴防错位：仅明确指定左右(Y)却错把唯一位移塞进 dx_mm 时自动搬回 dy_mm
        if want_y != 0 and want_x == 0 and abs(dy) < 1e-6 and abs(dx) > 1e-6:
            dy = float(want_y) * abs(dx)
            dx = 0.0
            fixed["dx_mm"] = dx
            fixed["dy_mm"] = dy
            notes.append(f"轴向纠偏: 左右指令修正为 dy_mm={dy:+.1f}")
        elif want_x != 0 and want_y == 0 and abs(dx) < 1e-6 and abs(dy) > 1e-6:
            dx = float(want_x) * abs(dy)
            dy = 0.0
            fixed["dx_mm"] = dx
            fixed["dy_mm"] = dy
            notes.append(f"轴向纠偏: 前后指令修正为 dx_mm={dx:+.1f}")
        else:
            if want_x != 0 and abs(dx) > 1e-6 and (dx * want_x < 0):
                old_dx = dx
                dx = float(want_x) * abs(dx)
                fixed["dx_mm"] = dx
                notes.append(f"符号防反转: dx_mm {old_dx:+.1f}->{dx:+.1f}")
            if want_y != 0 and abs(dy) > 1e-6 and (dy * want_y < 0):
                old_dy = dy
                dy = float(want_y) * abs(dy)
                fixed["dy_mm"] = dy
                notes.append(f"符号防反转: dy_mm {old_dy:+.1f}->{dy:+.1f}")

    elif tool_name == "nudge_z":
        want_z = _expected_axis_sign(clean, _DIR_Z_POS_RE, _DIR_Z_NEG_RE)
        try:
            dz = float(fixed.get("dz_mm", 0.0) or 0.0)
        except (TypeError, ValueError):
            dz = 0.0
        if want_z != 0 and abs(dz) > 1e-6 and (dz * want_z < 0):
            old_dz = dz
            dz = float(want_z) * abs(dz)
            fixed["dz_mm"] = dz
            notes.append(f"符号防反转: dz_mm {old_dz:+.1f}->{dz:+.1f}")

    elif tool_name == "adjust_tilt":
        want_t = _expected_axis_sign(clean, _DIR_TILT_POS_RE, _DIR_TILT_NEG_RE)
        try:
            deg = float(fixed.get("delta_deg", 0.0) or 0.0)
        except (TypeError, ValueError):
            deg = 0.0
        if want_t != 0 and abs(deg) > 1e-6 and (deg * want_t < 0):
            old_deg = deg
            deg = float(want_t) * abs(deg)
            fixed["delta_deg"] = deg
            notes.append(f"符号防反转: delta_deg {old_deg:+.1f}->{deg:+.1f}")

    return fixed, ("；".join(notes) if notes else None)


# ---------------------------------------------------------------------------
# 2. OpenAI / 本地 OpenAI 兼容 SSE 真流式客户端（精确测 TTFT & tok/s）
# ---------------------------------------------------------------------------

def stream_local_openai_chat(
    *,
    base_url: str,
    model_id: str,
    system_prompt: str,
    user_text: str,
    frames_jpeg: list[bytes],
    response_schema: dict[str, Any],
    max_tokens: int = LOCAL_COMMAND_MAX_TOKENS,
    timeout: float = 15.0,
    cancel_event: threading.Event | None = None,
    on_first_token: Callable[[float], None] | None = None,
    api_key: str | None = None,
    use_proxy: bool = False,
    on_connection: Callable[[http.client.HTTPConnection | None], None] | None = None,
) -> dict[str, Any]:
    """同步执行 OpenAI `/v1/chat/completions` SSE 真流式请求（支持云端 OpenAI 与本地 vLLM/Ollama）。"""
    content_parts: list[dict[str, Any]] = []
    for jpg in frames_jpeg:
        if not jpg:
            continue
        b64 = base64.b64encode(jpg).decode("ascii")
        content_parts.append({
            "type": "image_url",
            "image_url": {"url": f"data:image/jpeg;base64,{b64}"},
        })
    content_parts.append({"type": "text", "text": user_text})

    payload: dict[str, Any] = {
        "model": model_id,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": content_parts},
        ],
        "stream": True,
        "stream_options": {"include_usage": True},
        "temperature": 0.1,
        "max_tokens": int(max_tokens),
        "response_format": {
            "type": "json_schema",
            "json_schema": response_schema,
        },
    }

    t_start = time.monotonic()
    t_first: float | None = None
    chunks: list[str] = []
    delta_count = 0
    completion_tokens: int | None = None
    cancelled = False

    conn, prefix = _open_http_connection(base_url, timeout=timeout, use_proxy=use_proxy)
    if on_connection is not None:
        try:
            on_connection(conn)
        except Exception:
            pass
    try:
        raw_body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req_headers = {
            "Content-Type": "application/json",
            "Accept": "text/event-stream",
            "Connection": "close",
        }
        if api_key:
            req_headers["Authorization"] = f"Bearer {api_key}"
        conn.request(
            "POST",
            _build_api_path(prefix, "/v1/chat/completions"),
            body=raw_body,
            headers=req_headers,
        )
        resp = conn.getresponse()
        if resp.status < 200 or resp.status >= 300:
            err_body = resp.read(2048).decode("utf-8", errors="replace")
            raise RuntimeError(f"OpenAI 兼容端点返回 HTTP {resp.status}: {err_body[:240]}")

        ctype = (resp.getheader("Content-Type") or "").lower()
        if "text/event-stream" not in ctype:
            # 容错：若服务端忽略 stream=True 返回普通 JSON
            raw = resp.read(2 * 1024 * 1024).decode("utf-8", errors="replace")
            t_first = time.monotonic()
            if on_first_token is not None:
                on_first_token((t_first - t_start) * 1000.0)
            doc = json.loads(raw) if raw else {}
            choices = doc.get("choices") or []
            if choices and isinstance(choices[0], dict):
                msg = choices[0].get("message") or {}
                txt = str(msg.get("content") or "")
                if txt:
                    chunks.append(txt)
                    delta_count = max(1, len(txt) // 2)
            usage = doc.get("usage")
            if isinstance(usage, dict) and isinstance(usage.get("completion_tokens"), int):
                completion_tokens = usage["completion_tokens"]
        else:
            while True:
                if cancel_event is not None and cancel_event.is_set():
                    cancelled = True
                    break
                raw_line = resp.readline()
                if not raw_line:
                    break
                line = raw_line.decode("utf-8", errors="replace").strip()
                if not line or line.startswith(":"):
                    continue
                if not line.startswith("data:"):
                    continue
                data_str = line[5:].strip()
                if data_str == "[DONE]":
                    break
                try:
                    ev = json.loads(data_str)
                except ValueError:
                    continue
                usage = ev.get("usage")
                if isinstance(usage, dict) and isinstance(usage.get("completion_tokens"), int):
                    completion_tokens = usage["completion_tokens"]
                choices = ev.get("choices") or []
                if choices and isinstance(choices[0], dict):
                    delta = choices[0].get("delta") or {}
                    piece = delta.get("content")
                    if piece:
                        if t_first is None:
                            t_first = time.monotonic()
                            if on_first_token is not None:
                                on_first_token((t_first - t_start) * 1000.0)
                        chunks.append(str(piece))
                        delta_count += 1
    finally:
        if on_connection is not None:
            try:
                on_connection(None)
            except Exception:
                pass
        try:
            conn.close()
        except Exception:
            pass

    t_end = time.monotonic()
    total_ms = round((t_end - t_start) * 1000.0, 1)
    ttft_ms = round((t_first - t_start) * 1000.0, 1) if t_first is not None else None
    out_tok = completion_tokens if (completion_tokens is not None and completion_tokens > 0) else delta_count
    decode_s = max(0.005, t_end - t_first) if (t_first is not None and t_end > t_first) else max(0.005, t_end - t_start)
    decode_tps = round(out_tok / decode_s, 1) if out_tok > 0 else None

    return {
        "text": "".join(chunks),
        "ttft_ms": ttft_ms,
        "total_ms": total_ms,
        "output_tokens": out_tok,
        "decode_tps": decode_tps,
        "cancelled": cancelled,
    }


stream_openai_chat = stream_local_openai_chat


# ---------------------------------------------------------------------------
# 3. 本地 ov-streaming 主动盯屏 HTTP/SSE 会话客户端
# ---------------------------------------------------------------------------

class LocalOVStreamingClient:
    """严格对齐实测 `ov-streaming serve` HTTP/SSE 协议的纯标准库客户端。"""

    def __init__(self, base_url: str, *, timeout: float = 10.0) -> None:
        self.base_url = validate_local_base_url(base_url) or ""
        self.timeout = float(timeout)
        self.session_id: str | None = None
        self._closed = False
        self._sse_conn: http.client.HTTPConnection | None = None
        self._lock = threading.Lock()

    def open_session(
        self,
        *,
        max_responses: int = 2,
        max_response_tokens: int = 96,
        max_visual_frames: int = 32,
        compact_to_visual_frames: int = 16,
    ) -> tuple[str, float]:
        body = {
            "max_responses": max(1, min(2, int(max_responses))),
            "max_response_tokens": max(16, min(128, int(max_response_tokens))),
            "max_visual_frames": int(max_visual_frames),
            "compact_to_visual_frames": int(compact_to_visual_frames),
        }
        status, data, ms = _http_json_direct(
            self.base_url,
            "POST",
            "/v1/ov/sessions",
            body=body,
            timeout=self.timeout,
        )
        if status < 200 or status >= 300:
            raise RuntimeError(f"ov-streaming 创建会话失败 HTTP {status}: {data}")
        sid = str(data.get("session_id") or data.get("id") or "").strip()
        if not sid:
            raise RuntimeError(f"ov-streaming 创建会话未返回 session_id: {data}")
        self.session_id = sid
        self._closed = False
        return sid, ms

    def push_frame_message(
        self,
        jpeg_bytes: bytes,
        *,
        timestamp_sec: float,
        prompt: str | None = None,
    ) -> tuple[dict[str, Any], float]:
        if not self.session_id:
            raise RuntimeError("ov-streaming 会话未初始化")
        b64 = base64.b64encode(jpeg_bytes).decode("ascii")
        content: list[dict[str, Any]] = [
            {
                "type": "image_url",
                "image_url": {"url": f"data:image/jpeg;base64,{b64}"},
                "timestamp_sec": round(max(0.0, float(timestamp_sec)), 3),
            }
        ]
        if prompt:
            content.append({"type": "text", "text": str(prompt)})
        status, data, ms = _http_json_direct(
            self.base_url,
            "POST",
            f"/v1/ov/sessions/{self.session_id}/messages",
            body={"role": "user", "content": content, "timestamp_sec": round(max(0.0, float(timestamp_sec)), 3)},
            timeout=self.timeout,
        )
        if status < 200 or status >= 300:
            raise RuntimeError(f"ov-streaming 推帧失败 HTTP {status}: {data}")
        return data, ms

    def push_text_message(self, text: str, *, timestamp_sec: float) -> tuple[dict[str, Any], float]:
        if not self.session_id:
            raise RuntimeError("ov-streaming 会话未初始化")
        status, data, ms = _http_json_direct(
            self.base_url,
            "POST",
            f"/v1/ov/sessions/{self.session_id}/messages",
            body={
                "role": "user",
                "content": [{"type": "text", "text": str(text)}],
                "timestamp_sec": round(max(0.0, float(timestamp_sec)), 3),
            },
            timeout=self.timeout,
        )
        if status < 200 or status >= 300:
            raise RuntimeError(f"ov-streaming 文本指令失败 HTTP {status}: {data}")
        return data, ms

    def cancel_response(self, response_id: str) -> bool:
        if not self.session_id or not response_id:
            return False
        try:
            status, _, _ = _http_json_direct(
                self.base_url,
                "DELETE",
                f"/v1/ov/sessions/{self.session_id}/responses/{response_id}",
                timeout=3.0,
            )
            return 200 <= status < 300
        except Exception:
            return False

    def consume_events(
        self,
        *,
        on_event: Callable[[str, dict[str, Any]], None],
        stop_flag: threading.Event,
    ) -> None:
        if not self.session_id:
            return
        conn, prefix = _open_direct_connection(self.base_url, timeout=30.0)
        with self._lock:
            self._sse_conn = conn
        try:
            conn.request(
                "GET",
                f"{prefix}/v1/ov/sessions/{self.session_id}/events",
                headers={"Accept": "text/event-stream", "Connection": "close"},
            )
            resp = conn.getresponse()
            if resp.status < 200 or resp.status >= 300:
                raise RuntimeError(f"ov-streaming SSE 订阅失败 HTTP {resp.status}")
            cur_event = ""
            data_lines: list[str] = []
            while not stop_flag.is_set():
                raw = resp.readline()
                if not raw:
                    break
                line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
                if line == "":
                    if data_lines:
                        raw_data = "\n".join(data_lines).strip()
                        data_lines.clear()
                        try:
                            payload = json.loads(raw_data)
                            if not isinstance(payload, dict):
                                payload = {"data": payload}
                        except ValueError:
                            payload = {"raw": raw_data}
                        ev_name = cur_event or str(payload.get("type") or "message")
                        cur_event = ""
                        on_event(ev_name, payload)
                        if ev_name == "session.closed":
                            break
                    continue
                if line.startswith(":"):
                    continue
                if line.startswith("event:"):
                    cur_event = line[6:].strip()
                elif line.startswith("data:"):
                    data_lines.append(line[5:].strip())
        except OSError:
            if not stop_flag.is_set():
                raise
        finally:
            with self._lock:
                self._sse_conn = None
            try:
                conn.close()
            except Exception:
                pass

    def close_session(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            sid = self.session_id
            sse_conn = self._sse_conn
        if sse_conn is not None:
            try:
                sse_conn.close()
            except Exception:
                pass
        if not sid:
            return
        closed_ok = False
        try:
            status, _, _ = _http_json_direct(
                self.base_url,
                "POST",
                f"/v1/ov/sessions/{sid}/close",
                body={},
                timeout=3.0,
            )
            closed_ok = 200 <= status < 300
        except Exception:
            closed_ok = False
        if not closed_ok:
            # 异常兜底 DELETE 释放远端槽位，防止 503 槽位泄漏
            try:
                _http_json_direct(self.base_url, "DELETE", f"/v1/ov/sessions/{sid}", timeout=3.0)
            except Exception:
                pass


# ---------------------------------------------------------------------------
# 4. 纯标准库 16kHz PCM 能量 VAD（550ms 静音自动切句）与本地 ASR 客户端
# ---------------------------------------------------------------------------

def compute_pcm16_rms(pcm_bytes: bytes) -> float:
    """计算 16-bit signed little-endian mono PCM 的归一化 RMS 能量（范围 [0.0, 1.0]）。"""
    usable = len(pcm_bytes) - (len(pcm_bytes) % 2)
    if usable <= 0:
        return 0.0
    samples = array("h")
    samples.frombytes(pcm_bytes[:usable])
    if sys.byteorder != "little":
        samples.byteswap()
    n = len(samples)
    if n <= 0:
        return 0.0
    acc = 0
    for s in samples:
        acc += s * s
    return math.sqrt(acc / n) / 32768.0


class PCMEnergyVAD:
    """面向浏览器持续 PCM 音频流的纯标准库能量 VAD 与句末静音切分器。

    - 支持任意偶数长度分块输入（前端典型 160ms/包），内部以 20ms 子帧精细切分；
    - 自适应跟踪安静底噪并保留 240ms 前导缓冲（防吞首字）；
    - 说话后连续静音达到 ``silence_ms``（默认 550ms）自动切出完整语音句送本地 ASR；
    - 单句超过 ``max_utterance_ms``（默认 12s）强制切句防内存积压；
    - 收到显式 ``flush()``（按住说话松手 / 闭麦 `?end=1`）时立即吐出未完结语音，并兼容低幅兜底。
    """

    def __init__(
        self,
        *,
        sample_rate: int = 16000,
        frame_ms: int = 20,
        silence_ms: int = DEFAULT_VAD_SILENCE_MS,
        min_speech_ms: int = DEFAULT_VAD_MIN_SPEECH_MS,
        pre_roll_ms: int = DEFAULT_VAD_PRE_ROLL_MS,
        tail_keep_ms: int = DEFAULT_VAD_TAIL_KEEP_MS,
        max_utterance_ms: int = DEFAULT_VAD_MAX_UTTERANCE_MS,
        speech_rms_threshold: float = DEFAULT_VAD_RMS_THRESHOLD,
        max_fallback_bytes: int = 512 * 1024,
    ) -> None:
        self.sample_rate = max(8000, int(sample_rate))
        self.frame_ms = max(10, int(frame_ms))
        self.frame_bytes = max(2, int(self.sample_rate * self.frame_ms / 1000) * 2)
        self.silence_ms = max(200, int(silence_ms))
        self.min_speech_ms = max(self.frame_ms, int(min_speech_ms))
        self.pre_roll_frames = max(1, int(pre_roll_ms // self.frame_ms))
        self.tail_keep_ms = max(0, min(self.silence_ms, int(tail_keep_ms)))
        self.max_utterance_bytes = max(self.frame_bytes * 10, int(self.sample_rate * max_utterance_ms / 1000) * 2)
        self.speech_rms_threshold = max(0.002, float(speech_rms_threshold))
        self.max_fallback_bytes = max(self.frame_bytes * 10, int(max_fallback_bytes))

        self._residual = bytearray()
        self._pre_roll: deque[bytes] = deque(maxlen=self.pre_roll_frames)
        self._in_speech = False
        self._candidate_frames: list[bytes] = []
        self._candidate_speech_ms = 0
        self._candidate_gap_ms = 0
        self._utt_buf = bytearray()
        self._utt_speech_ms = 0
        self._utt_silence_ms = 0
        self._noise_floor = 0.003
        self._raw_fallback = bytearray()
        self._emitted_since_reset = False
        self._utterances_emitted = 0
        self._last_rms = 0.0

    def reset(self) -> None:
        """清空当前说话缓冲与起音状态（保留累计统计或新会话归零）。"""
        self._residual.clear()
        self._pre_roll.clear()
        self._in_speech = False
        self._candidate_frames.clear()
        self._candidate_speech_ms = 0
        self._candidate_gap_ms = 0
        self._utt_buf.clear()
        self._utt_speech_ms = 0
        self._utt_silence_ms = 0
        self._noise_floor = 0.003
        self._raw_fallback.clear()
        self._emitted_since_reset = False
        self._last_rms = 0.0

    def _effective_threshold(self) -> float:
        return max(self.speech_rms_threshold, min(0.045, self._noise_floor * 2.6))

    def _emit_current_utterance(self, *, trim_silence_ms: int = 0) -> bytes | None:
        if not self._utt_buf:
            return None
        if trim_silence_ms > 0:
            trim_bytes = int(self.sample_rate * trim_silence_ms / 1000) * 2
            trim_bytes -= trim_bytes % 2
            min_keep = min(len(self._utt_buf), max(self.frame_bytes * 4, int(self.sample_rate * self._utt_speech_ms / 1000) * 2))
            if trim_bytes > 0 and len(self._utt_buf) - trim_bytes >= min_keep:
                del self._utt_buf[-trim_bytes:]
        out = bytes(self._utt_buf)
        self._utt_buf.clear()
        self._in_speech = False
        self._utt_speech_ms = 0
        self._utt_silence_ms = 0
        self._candidate_frames.clear()
        self._candidate_speech_ms = 0
        self._candidate_gap_ms = 0
        self._pre_roll.clear()
        self._raw_fallback.clear()
        self._emitted_since_reset = True
        self._utterances_emitted += 1
        return out if out else None

    def _process_frame(self, frame: bytes) -> bytes | None:
        rms = compute_pcm16_rms(frame)
        self._last_rms = rms
        thresh = self._effective_threshold()
        is_voiced = rms >= thresh

        if not self._in_speech:
            if is_voiced:
                self._candidate_frames.append(frame)
                self._candidate_speech_ms += self.frame_ms
                self._candidate_gap_ms = 0
                if self._candidate_speech_ms >= self.min_speech_ms:
                    self._in_speech = True
                    self._utt_buf.clear()
                    for pre in self._pre_roll:
                        self._utt_buf.extend(pre)
                    for cand in self._candidate_frames:
                        self._utt_buf.extend(cand)
                    self._utt_speech_ms = self._candidate_speech_ms
                    self._utt_silence_ms = 0
                    self._candidate_frames.clear()
                    self._candidate_speech_ms = 0
                    self._candidate_gap_ms = 0
            else:
                # 仅在非语音段慢速自适应跟踪底噪（夹紧防噪音拉爆门槛）
                self._noise_floor = max(0.001, min(0.016, self._noise_floor * 0.94 + rms * 0.06))
                if self._candidate_frames:
                    self._candidate_gap_ms += self.frame_ms
                    if self._candidate_gap_ms <= self.frame_ms:
                        self._candidate_frames.append(frame)
                    else:
                        for old in self._candidate_frames:
                            self._pre_roll.append(old)
                        self._candidate_frames.clear()
                        self._candidate_speech_ms = 0
                        self._candidate_gap_ms = 0
                        self._pre_roll.append(frame)
                else:
                    self._pre_roll.append(frame)
            return None

        # 语音进行态
        self._utt_buf.extend(frame)
        if is_voiced:
            self._utt_speech_ms += self.frame_ms
            self._utt_silence_ms = 0
        else:
            self._utt_silence_ms += self.frame_ms

        if self._utt_silence_ms >= self.silence_ms:
            trim_ms = max(0, self._utt_silence_ms - self.tail_keep_ms)
            return self._emit_current_utterance(trim_silence_ms=trim_ms)

        if len(self._utt_buf) >= self.max_utterance_bytes:
            return self._emit_current_utterance(trim_silence_ms=0)

        return None

    def feed(self, pcm_bytes: bytes) -> list[bytes]:
        """喂入一段 16-bit mono PCM，返回本包触发自动切句的完整语音片段列表（0..N 句）。"""
        emitted: list[bytes] = []
        if not pcm_bytes:
            return emitted

        # 仅在尚未触发过自动切句时维护 PTT 轻声兜底缓冲（严格封顶）
        if not self._emitted_since_reset:
            self._raw_fallback.extend(pcm_bytes)
            if len(self._raw_fallback) > self.max_fallback_bytes:
                del self._raw_fallback[:-self.max_fallback_bytes]

        self._residual.extend(pcm_bytes)
        fb = self.frame_bytes
        while len(self._residual) >= fb:
            frame = bytes(self._residual[:fb])
            del self._residual[:fb]
            utt = self._process_frame(frame)
            if utt:
                emitted.append(utt)
        return emitted

    def flush(self) -> bytes | None:
        """在收到显式语音流结束（PTT 松手 / 闭麦 `?end=1`）时立即结算剩余有效语音。"""
        tail_bytes = bytes(self._residual)
        self._residual.clear()
        even_tail = tail_bytes[: len(tail_bytes) - (len(tail_bytes) % 2)]

        out: bytes | None = None
        if self._in_speech:
            if even_tail:
                self._utt_buf.extend(even_tail)
            if self._utt_speech_ms >= max(60, self.frame_ms * 3):
                out = self._emit_current_utterance(trim_silence_ms=0)
        elif self._candidate_frames and self._candidate_speech_ms >= max(60, self.frame_ms * 3):
            buf = bytearray()
            for pre in self._pre_roll:
                buf.extend(pre)
            for cand in self._candidate_frames:
                buf.extend(cand)
            if even_tail:
                buf.extend(even_tail)
            out = bytes(buf) if buf else None
            if out:
                self._utterances_emitted += 1
        elif (not self._emitted_since_reset) and self._raw_fallback:
            # 兼容 PTT 极轻声语音及低幅测试音频：全 0 静音丢弃，非零才送 ASR
            if any(self._raw_fallback):
                raw = bytes(self._raw_fallback)
                even_len = len(raw) - (len(raw) % 2)
                out = raw[:even_len] if even_len > 0 else None
                if out:
                    self._utterances_emitted += 1

        # 结束当前语音流段，复位缓冲以备下一次开麦
        self.reset()
        return out

    def snapshot_state(self) -> dict[str, Any]:
        bytes_per_ms = (self.sample_rate * 2) / 1000.0
        return {
            "enabled": True,
            "in_speech": self._in_speech,
            "silence_threshold_ms": self.silence_ms,
            "speech_ms": self._utt_speech_ms,
            "silence_ms": self._utt_silence_ms,
            "buffered_ms": round(len(self._utt_buf) / bytes_per_ms, 1) if self._utt_buf else 0.0,
            "last_rms": round(self._last_rms, 4),
            "noise_floor": round(self._noise_floor, 4),
            "effective_threshold": round(self._effective_threshold(), 4),
            "utterances_emitted": self._utterances_emitted,
        }


def pcm16k_to_wav_bytes(pcm_bytes: bytes, *, sample_rate: int = 16000) -> bytes:
    """将 16kHz 16-bit mono PCM 封装为标准 WAV 字节。"""
    bio = BytesIO()
    with wave.open(bio, "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)
        wf.setframerate(int(sample_rate))
        wf.writeframes(pcm_bytes)
    return bio.getvalue()


def transcribe_pcm_via_local_asr(
    asr_base_url: str,
    pcm_bytes: bytes,
    *,
    sample_rate: int = 16000,
    language: str = "zh",
    timeout: float = 10.0,
    api_key: str | None = None,
    model: str = "local-asr",
    use_proxy: bool = False,
) -> tuple[str, float]:
    """调用 OpenAI 兼容 `/v1/audio/transcriptions` 接口将 PCM 转为文本（支持本地 ASR 与 OpenAI Whisper）。"""
    clean = validate_local_base_url(asr_base_url, field_name="local_asr_url")
    if not clean:
        raise RuntimeError("未配置 ASR 端点 URL")
    wav_bytes = pcm16k_to_wav_bytes(pcm_bytes, sample_rate=sample_rate)
    boundary = f"----HubASR{uuid.uuid4().hex}"
    parts = [
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\n{model}\r\n".encode("utf-8"),
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"language\"\r\n\r\n{language}\r\n".encode("utf-8"),
        (
            f"--{boundary}\r\n"
            "Content-Disposition: form-data; name=\"file\"; filename=\"speech.wav\"\r\n"
            "Content-Type: audio/wav\r\n\r\n"
        ).encode("utf-8")
        + wav_bytes
        + b"\r\n",
        f"--{boundary}--\r\n".encode("utf-8"),
    ]
    body = b"".join(parts)

    t0 = time.monotonic()
    conn, prefix = _open_http_connection(clean, timeout=timeout, use_proxy=use_proxy)
    try:
        endpoint = prefix if prefix.endswith("/transcriptions") else _build_api_path(prefix, "/v1/audio/transcriptions")
        req_headers = {
            "Content-Type": f"multipart/form-data; boundary={boundary}",
            "Accept": "application/json",
            "Connection": "close",
        }
        if api_key:
            req_headers["Authorization"] = f"Bearer {api_key}"
        conn.request(
            "POST",
            endpoint,
            body=body,
            headers=req_headers,
        )
        resp = conn.getresponse()
        raw = resp.read(512 * 1024)
        elapsed_ms = round((time.monotonic() - t0) * 1000.0, 1)
        if resp.status < 200 or resp.status >= 300:
            raise RuntimeError(f"ASR 端点返回 HTTP {resp.status}: {raw.decode('utf-8', errors='replace')[:200]}")
        data = json.loads(raw.decode("utf-8", errors="replace")) if raw else {}
        text = str(data.get("text") or "").strip() if isinstance(data, dict) else ""
        return text, elapsed_ms
    finally:
        conn.close()


def transcribe_pcm_via_openai_asr(
    pcm_bytes: bytes,
    *,
    api_key: str,
    base_url: str = OPENAI_DEFAULT_BASE_URL,
    model: str = OPENAI_DEFAULT_ASR_MODEL,
    sample_rate: int = 16000,
    language: str = "zh",
    timeout: float = 12.0,
) -> tuple[str, float]:
    """调用 OpenAI Whisper / Transcribe 接口将 16kHz PCM 转为文本。"""
    return transcribe_pcm_via_local_asr(
        base_url,
        pcm_bytes,
        sample_rate=sample_rate,
        language=language,
        timeout=timeout,
        api_key=api_key,
        model=model,
        use_proxy=True,
    )
