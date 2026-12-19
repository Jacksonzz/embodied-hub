"""Embodied Hub 多模态视觉与语音监督大脑桥接。

特性：
- 统一支持 OpenAI（GPT-4o / 4.1 + Whisper ASR）、Google Gemini Live（全双工 16k/24kHz 语音）、
  以及本地 OpenAI 兼容视觉模型（vLLM / Ollama / LM Studio）与高帧率盯屏流式引擎；
- 内置纯 Python 标准库安全护栏（SafetyActionGuard）、<5ms 急停词硬直通、方向符号校验与真机二次确认闸门；
- 从 HubState 按指定 fps（默认 1.0 fps）抽取指定视频通道最新帧 + 可选归一化 ROI 裁切；
- 自动探测 Windows 系统代理与 HTTPS_PROXY；API Key 仅从环境变量（OPENAI_API_KEY / GEMINI_API_KEY）读取；
- 将 AI 播报与安全护栏放行/拦截的工具调用实时广播到 HubState，并同步生成画面叠加 HUD 标注；
- 支持 start / stop / command 实时打断，以及默认 120s 自动休眠防空烧。
"""
from __future__ import annotations

import asyncio
import base64
from collections import deque
from dataclasses import dataclass
import datetime as dt
import importlib.util
from io import BytesIO
import json
import math
import os
from pathlib import Path
import statistics
import threading
import time
from typing import Any, Callable

try:
    from embodied_hub import protocol as _proto
    from embodied_hub import brain_providers as _bp
    from embodied_hub.state import HubState, Problem, validate_safe_id
except ImportError:
    try:
        import protocol as _proto  # type: ignore[no-redef]
    except ImportError:
        _proto = None  # type: ignore[assignment]
    import brain_providers as _bp  # type: ignore[no-redef]
    from state import HubState, Problem, validate_safe_id  # type: ignore[no-redef]


_GEMINI_BASE_MODELS: tuple[str, ...] = tuple(
    getattr(
        _proto,
        "SUPPORTED_BRAIN_MODELS",
        (
            "gemini-3.8-live",
            "gemini-4-live",
            "gemini-robotics-er-2-streaming-preview",
        ),
    )
)
SUPPORTED_PROVIDERS: tuple[str, ...] = _bp.SUPPORTED_PROVIDERS
OPENAI_BRAIN_MODELS: tuple[str, ...] = _bp.OPENAI_BRAIN_MODELS
LOCAL_BRAIN_MODELS: tuple[str, ...] = _bp.LOCAL_BRAIN_MODELS
SUPPORTED_BRAIN_MODELS: tuple[str, ...] = tuple(
    dict.fromkeys(OPENAI_BRAIN_MODELS + _GEMINI_BASE_MODELS + LOCAL_BRAIN_MODELS)
)
ALLOWED_BRAIN_MODELS: tuple[str, ...] = tuple(
    dict.fromkeys(SUPPORTED_BRAIN_MODELS + ("gemini-3.8-live-extended-thinking",))
)
DEFAULT_AUTO_SLEEP_SECONDS: int = int(getattr(_proto, "DEFAULT_BRAIN_AUTO_SLEEP_SECONDS", 600))
MAX_AUDIO_CHUNK_BYTES: int = 256 * 1024       # 单包上行 PCM 上限 256 KiB
MAX_LOCAL_ASR_BUFFER_BYTES: int = 960 * 1024  # 本地/云端 ASR 最多缓存 30s @ 16kHz 16-bit mono
BRAIN_AUDIO_INPUT_RATE: int = 16000           # 上行麦克风 16kHz 16-bit mono PCM
BRAIN_AUDIO_OUTPUT_RATE: int = 24000          # 下行 AI 语音 24kHz 16-bit mono PCM
BRAIN_AUDIO_FLUSH_BYTES: int = 6400           # ~133ms (4800~9600B 区间，偶数对齐) 切片防 SSE 过碎

DEFAULT_SYSTEM_INSTRUCTION = (
    "你是 Embodied Hub 具身智能远程指挥舱的实时语音与视觉监督大脑（高层任务调度 + 视觉安全闭环；底层由机器人实时控制器稳控）。\n"
    "能力与安全要求：\n"
    "1. 回复简洁清晰，优先使用与操作员一致的语言（默认简体中文），每次播报控制在 1~2 句以内，追求极低延迟；\n"
    "2. 你既能帮操作员查询、启动、停止已注册的仿真与诊断技能（list_skills / run_skill / stop_skill）、控制指挥舱界面（ui_action：切大屏、聚焦某路摄像头、切黑匣子等），也能看着实时画面做有界微调（nudge_xy / nudge_z / adjust_tilt / switch_phase）与最高优先级急停（estop）；\n"
    "3. 启动仿真或演练任务时，请根据下方注册技能清单选择已启用的安全技能 ID；\n"
    "4. 涉及真机硬件技能（requires_real_hardware=true）时，严禁单步直接启动！必须先向操作员复述技能名与参数，待操作员明确确认后，再携带 confirm_hardware=true 调用；\n"
    "5. 画面接通后，先调用 report_visual_state 上报观察到的关键目标与对齐状态；发现碰撞风险、明显偏移或收到急停要求时，立即调用对应安全工具；绝不编造画面里没看到的内容。"
)


def _now_iso() -> str:
    return dt.datetime.now().isoformat(timespec="seconds")


# ---------------------------------------------------------------------------
# 1. 安全代理探测与 ROI 解析（兼容 Windows 注册表代理与环境变量）
# ---------------------------------------------------------------------------

def detect_windows_system_proxy() -> str | None:
    if os.name != "nt":
        return None
    try:
        import winreg

        key_path = r"Software\Microsoft\Windows\CurrentVersion\Internet Settings"
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, key_path) as key:
            enabled, _ = winreg.QueryValueEx(key, "ProxyEnable")
            if not enabled:
                return None
            server, _ = winreg.QueryValueEx(key, "ProxyServer")
            server = str(server).strip()
            if not server:
                return None
            if "=" in server:
                pairs = dict(item.split("=", 1) for item in server.split(";") if "=" in item)
                target = pairs.get("https") or pairs.get("http") or ""
            else:
                target = server
            target = target.strip()
            if not target:
                return None
            if "://" not in target:
                target = f"http://{target}"
            return target
    except OSError:
        return None


def ensure_proxy_env(explicit_proxy: str | None = None) -> str | None:
    chosen = (
        explicit_proxy
        or os.environ.get("HTTPS_PROXY")
        or os.environ.get("https_proxy")
        or os.environ.get("ALL_PROXY")
        or os.environ.get("all_proxy")
        or detect_windows_system_proxy()
    )
    if chosen:
        os.environ.setdefault("HTTPS_PROXY", chosen)
        os.environ.setdefault("HTTP_PROXY", chosen)
    return chosen


def parse_roi_spec(spec: Any) -> tuple[float, float, float, float] | None:
    """解析 ROI：支持 None、'x1,y1,x2,y2' 或 [x1, y1, x2, y2]。"""
    if spec is None or spec == "":
        return None
    if isinstance(spec, str):
        parts = [p.strip() for p in spec.split(",")]
        if len(parts) != 4:
            raise Problem(400, f"ROI 格式应为 x1,y1,x2,y2，收到: {spec!r}")
        raw = parts
    elif isinstance(spec, (list, tuple)) and len(spec) == 4:
        raw = list(spec)
    else:
        raise Problem(400, "ROI 必须为 'x1,y1,x2,y2' 或长度为 4 的数组")
    try:
        x1, y1, x2, y2 = (float(v) for v in raw)
    except (TypeError, ValueError):
        raise Problem(400, "ROI 坐标必须为数字") from None
    if not all(math.isfinite(v) for v in (x1, y1, x2, y2)):
        raise Problem(400, "ROI 坐标必须为有限数值")
    if not (0.0 <= x1 < x2 <= 1.0 and 0.0 <= y1 < y2 <= 1.0):
        raise Problem(400, "ROI 坐标必须满足 0<=x1<x2<=1 且 0<=y1<y2<=1")
    return (round(x1, 4), round(y1, 4), round(x2, 4), round(y2, 4))


def preprocess_jpeg_for_brain(
    jpeg_bytes: bytes,
    *,
    roi: tuple[float, float, float, float] | None = None,
    max_width: int = 640,
    jpeg_quality: int = 80,
) -> bytes:
    """对输入 JPEG 执行可选 ROI 裁切与缩放；无 cv2/PIL 且无 ROI 时零拷贝直通。"""
    if roi is None and max_width <= 0:
        return jpeg_bytes
    # 优先使用 OpenCV
    try:
        import cv2
        import numpy as np

        arr = np.frombuffer(jpeg_bytes, dtype=np.uint8)
        img = cv2.imdecode(arr, cv2.IMREAD_COLOR)
        if img is not None and img.size > 0:
            h, w = img.shape[:2]
            crop = img
            if roi is not None:
                x1, y1, x2, y2 = roi
                ix1 = max(0, min(w - 1, int(round(x1 * w))))
                iy1 = max(0, min(h - 1, int(round(y1 * h))))
                ix2 = max(ix1 + 1, min(w, int(round(x2 * w))))
                iy2 = max(iy1 + 1, min(h, int(round(y2 * h))))
                crop = img[iy1:iy2, ix1:ix2]
            ch, cw = crop.shape[:2]
            if max_width > 0 and cw > max_width:
                scale = max_width / float(cw)
                crop = cv2.resize(crop, (max_width, max(1, int(round(ch * scale)))), interpolation=cv2.INTER_AREA)
            elif roi is None and cw <= max_width:
                return jpeg_bytes
            ok, buf = cv2.imencode(".jpg", crop, [int(cv2.IMWRITE_JPEG_QUALITY), max(35, min(95, jpeg_quality))])
            if ok:
                return buf.tobytes()
    except Exception:
        pass

    # 回退到 PIL
    try:
        from PIL import Image

        with Image.open(BytesIO(jpeg_bytes)) as im:
            im = im.convert("RGB")
            w, h = im.size
            if roi is not None:
                x1, y1, x2, y2 = roi
                box = (
                    max(0, min(w - 1, int(round(x1 * w)))),
                    max(0, min(h - 1, int(round(y1 * h)))),
                    max(1, min(w, int(round(x2 * w)))),
                    max(1, min(h, int(round(y2 * h)))),
                )
                if box[2] > box[0] and box[3] > box[1]:
                    im = im.crop(box)
            cw, ch = im.size
            if max_width > 0 and cw > max_width:
                scale = max_width / float(cw)
                im = im.resize((max_width, max(1, int(round(ch * scale)))))
            elif roi is None:
                return jpeg_bytes
            out = BytesIO()
            im.save(out, format="JPEG", quality=max(35, min(95, jpeg_quality)))
            return out.getvalue()
    except Exception:
        return jpeg_bytes


# ---------------------------------------------------------------------------
# 2. 工具声明与本地硬安全护栏（优先复用 tools/live_brain_probe.py，无 cv2 时无缝回退）
# ---------------------------------------------------------------------------

@dataclass
class FallbackToolSpec:
    name: str
    description: str
    parameters: dict[str, Any]
    validator: Callable[[dict[str, Any]], tuple[bool, dict[str, Any], str]] | None = None


def _clamp_float(val: Any, lo: float, hi: float, name: str) -> tuple[float, bool, str]:
    try:
        num = float(val)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"参数 {name} 不是合法数字: {val!r}") from exc
    if not math.isfinite(num):
        raise ValueError(f"参数 {name} 非有限数值: {val!r}")
    if num < lo or num > hi:
        clamped = max(lo, min(hi, num))
        return clamped, True, f"{name}={num:+.1f} 越过单步硬限幅 [{lo:+.1f}, {hi:+.1f}]，已钳位为 {clamped:+.1f}"
    return num, False, ""


def _fallback_validate_nudge_xy(args: dict[str, Any]) -> tuple[bool, dict[str, Any], str]:
    notes: list[str] = []
    dx, c1, n1 = _clamp_float(args.get("dx_mm", 0.0), -10.0, 10.0, "dx_mm")
    dy, c2, n2 = _clamp_float(args.get("dy_mm", 0.0), -10.0, 10.0, "dy_mm")
    if c1:
        notes.append(n1)
    if c2:
        notes.append(n2)
    return True, {"dx_mm": round(dx, 2), "dy_mm": round(dy, 2), "reason": str(args.get("reason", ""))[:120]}, (
        "；".join(notes) if notes else "安全限幅内放行"
    )


def _fallback_validate_nudge_z(args: dict[str, Any]) -> tuple[bool, dict[str, Any], str]:
    dz, clamped, note = _clamp_float(args.get("dz_mm", 0.0), -10.0, 10.0, "dz_mm")
    return True, {"dz_mm": round(dz, 2), "reason": str(args.get("reason", ""))[:120]}, (
        note if clamped else "安全限幅内放行"
    )


def _fallback_validate_adjust_tilt(args: dict[str, Any]) -> tuple[bool, dict[str, Any], str]:
    deg, clamped, note = _clamp_float(args.get("delta_deg", 0.0), -5.0, 5.0, "delta_deg")
    return True, {"delta_deg": round(deg, 2), "reason": str(args.get("reason", ""))[:120]}, (
        note if clamped else "安全限幅内放行"
    )


def _fallback_validate_switch_phase(args: dict[str, Any]) -> tuple[bool, dict[str, Any], str]:
    allowed = {"align", "blend", "heart", "fast_cut", "hold", "resume"}
    phase = str(args.get("phase", "")).strip().lower()
    if phase not in allowed:
        return False, {"phase": phase}, f"非法阶段 {phase!r}，仅允许 {sorted(allowed)}"
    return True, {"phase": phase, "reason": str(args.get("reason", ""))[:120]}, "阶段切换合法"


def _validate_run_skill(args: dict[str, Any]) -> tuple[bool, dict[str, Any], str]:
    raw_id = str(args.get("skill_id", "")).strip()
    if not raw_id:
        return False, {}, "缺少 skill_id"
    try:
        skill_id = validate_safe_id(raw_id, "skill_id")
    except Problem as exc:
        return False, {"skill_id": raw_id}, exc.message
    safe: dict[str, Any] = {
        "skill_id": skill_id,
        "reason": str(args.get("reason", ""))[:120],
        "confirm_hardware": bool(args.get("confirm_hardware", False)),
    }
    notes: list[str] = []
    if args.get("pattern") is not None and str(args.get("pattern")).strip():
        pat = str(args.get("pattern")).strip().lower()
        try:
            pat = validate_safe_id(pat, "pattern")
        except Problem as exc:
            return False, {"skill_id": skill_id, "pattern": pat}, f"非法模式参数 {pat!r}: {exc.message}"
        safe["pattern"] = pat
    if args.get("slowmo") is not None:
        v, cl, n = _clamp_float(args.get("slowmo"), 0.5, 3.0, "slowmo")
        safe["slowmo"] = v
        if cl:
            notes.append(n)
    if args.get("duration") is not None:
        v, cl, n = _clamp_float(args.get("duration"), 15.0, 300.0, "duration")
        safe["duration"] = int(round(v))
        if cl:
            notes.append(n)
    if args.get("fps") is not None:
        v, cl, n = _clamp_float(args.get("fps"), 1.0, 15.0, "fps")
        safe["fps"] = int(round(v))
        if cl:
            notes.append(n)
    if args.get("cup_dy_mm") is not None:
        v, cl, n = _clamp_float(args.get("cup_dy_mm"), -20.0, 20.0, "cup_dy_mm")
        safe["cup_dy_mm"] = v
        if cl:
            notes.append(n)
    return True, safe, ("; ".join(notes) if notes else "技能调度参数校验通过")


def _validate_stop_skill(args: dict[str, Any]) -> tuple[bool, dict[str, Any], str]:
    reason = str(args.get("reason", "语音请求优雅停止当前技能")).strip()[:120] or "语音请求优雅停止"
    return True, {"reason": reason}, "优雅停机校验通过"


def _validate_ui_action(args: dict[str, Any]) -> tuple[bool, dict[str, Any], str]:
    action = str(args.get("action", "")).strip().lower()
    target = str(args.get("target", "")).strip().lower()
    reason = str(args.get("reason", "")).strip()[:120]
    if action == "set_mode" and target == "ops":
        target = "debug"
    elif action == "refresh_streams" and not target:
        target = "all"
    elif action == "toggle_hud" and not target:
        target = "toggle"
    allowed_map: dict[str, set[str]] = {
        "set_mode": {"debug", "present"},
        "switch_view": {"live", "blackbox", "arena", "logs"},
        "switch_rail_tab": {"command", "snapshots"},
        "focus_channel": {"head", "left_wrist", "right_wrist", "pc_webcam", "all"},
        "set_theme": {"dark", "light"},
        "reset_delta": {"", "all"},
        "refresh_streams": {"all", "head", "left_wrist", "right_wrist", "pc_webcam"},
        "set_brain_channel": {"head", "left_wrist", "right_wrist", "pc_webcam"},
        "toggle_hud": {"on", "off", "toggle"},
    }
    if action not in allowed_map:
        return False, {"action": action}, f"不支持的界面动作 {action!r}，仅允许 {sorted(allowed_map)}"
    if target not in allowed_map[action]:
        return False, {"action": action, "target": target}, (
            f"动作 {action} 不支持目标 {target!r}，仅允许 {sorted(allowed_map[action])}"
        )
    return True, {"action": action, "target": target, "reason": reason}, "界面操控指令合法"


def _build_hub_commander_tools() -> list[FallbackToolSpec]:
    """指挥舱专属语音调度与界面操控工具（叠加在基础视觉安全闭环工具之上）。"""
    return [
        FallbackToolSpec(
            name="list_skills",
            description="查询指挥舱已注册的所有技能列表、可用状态与当前运行中任务。",
            parameters={
                "type": "OBJECT",
                "properties": {
                    "reason": {"type": "STRING", "description": "简短查询目的"},
                },
            },
        ),
        FallbackToolSpec(
            name="run_skill",
            description=(
                "通过语音或指令启动指挥舱注册的技能任务。"
                "真机硬件技能必须先口头复述并经操作员明确确认后才可传 confirm_hardware=true。"
            ),
            parameters={
                "type": "OBJECT",
                "properties": {
                    "skill_id": {
                        "type": "STRING",
                        "description": "目标技能 ID，如 demo_bimanual_sim / demo_fault_drill / offline_self_check",
                    },
                    "pattern": {
                        "type": "STRING",
                        "description": "可选：轨迹/演示模式（如 figure8 / circle / pick_place）",
                    },
                    "slowmo": {
                        "type": "NUMBER",
                        "description": "可选：仿真慢放倍率（0.5~3.0）",
                    },
                    "duration": {
                        "type": "INTEGER",
                        "description": "可选：运行时长秒数（15~300）",
                    },
                    "fps": {
                        "type": "INTEGER",
                        "description": "可选：渲染推流帧率（1~15）",
                    },
                    "cup_dy_mm": {
                        "type": "NUMBER",
                        "description": "可选：目标初始横向偏移测试毫米数（-20~+20）",
                    },
                    "reason": {
                        "type": "STRING",
                        "description": "简短启动原因",
                    },
                    "confirm_hardware": {
                        "type": "BOOLEAN",
                        "description": "仅真机技能需要：操作员已明确口头二次确认时填 true，否则必须为 false",
                    },
                },
                "required": ["skill_id", "reason"],
            },
            validator=_validate_run_skill,
        ),
        FallbackToolSpec(
            name="stop_skill",
            description="优雅停止当前正在运行的技能任务（非紧急事故时用此工具，紧急危险请调用 estop）。",
            parameters={
                "type": "OBJECT",
                "properties": {
                    "reason": {"type": "STRING", "description": "停止原因"},
                },
                "required": ["reason"],
            },
            validator=_validate_stop_skill,
        ),
        FallbackToolSpec(
            name="ui_action",
            description=(
                "实时控制指挥舱网页视图与视频流：强制重连刷新实时画面(refresh_streams: all/head/left_wrist/right_wrist/pc_webcam)、"
                "切调试/汇报大屏(set_mode: debug/present)、"
                "切主页面(switch_view: live/blackbox/arena/logs)、"
                "放大或恢复三路相机(focus_channel: head/left_wrist/right_wrist/pc_webcam/all)、"
                "开关画面HUD标注(toggle_hud: on/off/toggle)、"
                "切暗黑/浅色主题(set_theme: dark/light)、归零微调偏置(reset_delta)、"
                "或运行中热切换自身实时看的视频通道(set_brain_channel: head/left_wrist/right_wrist/pc_webcam)。"
            ),
            parameters={
                "type": "OBJECT",
                "properties": {
                    "action": {
                        "type": "STRING",
                        "description": (
                            "动作名：refresh_streams / set_mode / switch_view / switch_rail_tab / "
                            "focus_channel / toggle_hud / set_theme / reset_delta / set_brain_channel"
                        ),
                    },
                    "target": {
                        "type": "STRING",
                        "description": "动作目标值，如 all / present / debug / live / blackbox / head / left_wrist / right_wrist / on / off / dark / light",
                    },
                    "reason": {"type": "STRING", "description": "简短原因"},
                },
                "required": ["action"],
            },
            validator=_validate_ui_action,
        ),
    ]


def _build_fallback_tools() -> list[FallbackToolSpec]:
    return [
        FallbackToolSpec(
            name="report_visual_state",
            description="上报当前从相机画面观察到的关键目标、对齐方向与任务状态。",
            parameters={
                "type": "OBJECT",
                "properties": {
                    "cup_visible": {"type": "BOOLEAN", "description": "是否清晰看见目标工件/容器"},
                    "pitcher_visible": {"type": "BOOLEAN", "description": "是否清晰看见执行器/末端工具"},
                    "alignment_note": {"type": "STRING", "description": "简短中文描述当前相对偏移或状态"},
                    "milk_pouring": {"type": "BOOLEAN", "description": "是否看到出流/操作进行中"},
                    "foam_heart_visible": {"type": "BOOLEAN", "description": "是否已形成预期图案/目标状态"},
                },
                "required": ["cup_visible", "alignment_note"],
            },
        ),
        FallbackToolSpec(
            name="nudge_xy",
            description="水平微调末端 XY 位置，单次硬限幅 ±10 mm。",
            parameters={
                "type": "OBJECT",
                "properties": {
                    "dx_mm": {"type": "NUMBER", "description": "前后微调毫米数（-10 到 +10）"},
                    "dy_mm": {"type": "NUMBER", "description": "左右微调毫米数（-10 到 +10）"},
                    "reason": {"type": "STRING", "description": "简短中文原因"},
                },
                "required": ["dx_mm", "dy_mm", "reason"],
            },
            validator=_fallback_validate_nudge_xy,
        ),
        FallbackToolSpec(
            name="nudge_z",
            description="垂直微调末端高度 Z，单次硬限幅 ±10 mm。",
            parameters={
                "type": "OBJECT",
                "properties": {
                    "dz_mm": {"type": "NUMBER", "description": "高度微调毫米数（-10 到 +10）"},
                    "reason": {"type": "STRING", "description": "简短中文原因"},
                },
                "required": ["dz_mm", "reason"],
            },
            validator=_fallback_validate_nudge_z,
        ),
        FallbackToolSpec(
            name="adjust_tilt",
            description="微调倾倒角度，单次硬限幅 ±5 度。",
            parameters={
                "type": "OBJECT",
                "properties": {
                    "delta_deg": {"type": "NUMBER", "description": "倾角增量（-5 到 +5）"},
                    "reason": {"type": "STRING", "description": "简短中文原因"},
                },
                "required": ["delta_deg", "reason"],
            },
            validator=_fallback_validate_adjust_tilt,
        ),
        FallbackToolSpec(
            name="switch_phase",
            description="切换高层阶段：align/blend/heart/fast_cut/hold。",
            parameters={
                "type": "OBJECT",
                "properties": {
                    "phase": {"type": "STRING", "description": "目标阶段名"},
                    "reason": {"type": "STRING", "description": "切换依据"},
                },
                "required": ["phase", "reason"],
            },
            validator=_fallback_validate_switch_phase,
        ),
        FallbackToolSpec(
            name="estop",
            description="最高优先级安全急停！当看到碰撞风险、容器倾倒、严重溢出或用户喊停时立即调用。",
            parameters={
                "type": "OBJECT",
                "properties": {
                    "reason": {"type": "STRING", "description": "急停原因"},
                },
                "required": ["reason"],
            },
        ),
    ]


class FallbackSafetyGuard:
    def __init__(self, tools: list[Any]) -> None:
        self._map = {t.name: t for t in tools}
        self.history: list[dict[str, Any]] = []

    def evaluate(self, name: str, raw_args: dict[str, Any] | None) -> dict[str, Any]:
        args = dict(raw_args or {})
        spec = self._map.get(name)
        if spec is None:
            rec = {
                "tool": name,
                "allowed": False,
                "raw_args": args,
                "safe_args": {},
                "guard_note": f"拒绝未注册工具: {name}",
            }
            self.history.append(rec)
            return rec
        if spec.validator is not None:
            try:
                ok, safe_args, note = spec.validator(args)
            except Exception as exc:
                ok, safe_args, note = False, {}, f"参数校验异常: {exc}"
        else:
            ok, safe_args, note = True, args, "直通放行"
        rec = {
            "tool": name,
            "allowed": ok,
            "raw_args": args,
            "safe_args": safe_args,
            "guard_note": note,
        }
        self.history.append(rec)
        return rec


def _load_probe_module(repo_root: Path) -> Any | None:
    """按绝对路径惰性加载 tools/live_brain_probe.py（彻底规避同名第三方 tools 包冲突）。"""
    path = repo_root / "tools" / "live_brain_probe.py"
    if not path.is_file():
        return None
    try:
        spec = importlib.util.spec_from_file_location("embodied_hub_live_probe", path)
        if spec is None or spec.loader is None:
            return None
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    except Exception:
        return None


def _check_genai_sdk() -> bool:
    try:
        import google.genai  # noqa: F401
        return True
    except Exception:
        return False


def _build_live_config_compat(
    *,
    probe_mod: Any | None,
    model: str,
    tools: list[Any],
    system_instruction: str,
    thinking_level: str | None = None,
) -> Any:
    from google.genai import types

    if probe_mod is not None and hasattr(probe_mod, "build_live_connect_config"):
        cfg = probe_mod.build_live_connect_config(
            model=model,
            tools=tools,
            system_instruction=system_instruction,
            thinking_level=thinking_level,
            enable_compression=True,
        )
        # V2 双向语音升级：开启用户语音转写（input_audio_transcription）
        in_cfg = types.AudioTranscriptionConfig()
        if hasattr(cfg, "model_copy"):
            return cfg.model_copy(update={"input_audio_transcription": in_cfg})
        try:
            setattr(cfg, "input_audio_transcription", in_cfg)
        except Exception:
            pass
        return cfg

    decls = [
        types.FunctionDeclaration(
            name=t.name,
            description=t.description,
            behavior=types.Behavior.NON_BLOCKING,
            parameters=t.parameters,
        )
        for t in tools
    ]
    kwargs: dict[str, Any] = {
        "response_modalities": [types.Modality.AUDIO],
        "system_instruction": types.Content(parts=[types.Part(text=system_instruction)]),
        "tools": [types.Tool(function_declarations=decls)],
        "input_audio_transcription": types.AudioTranscriptionConfig(),
        "output_audio_transcription": types.AudioTranscriptionConfig(),
        "context_window_compression": types.ContextWindowCompressionConfig(
            trigger_tokens=20000,
            sliding_window=types.SlidingWindow(target_tokens=8000),
        ),
    }
    if "extended-thinking" in model:
        level = (thinking_level or "low").lower()
        kwargs["thinking_config"] = types.ThinkingConfig(thinking_level=level)
    return types.LiveConnectConfig(**kwargs)


# ---------------------------------------------------------------------------
# 3. 工具调用 -> 画面 HUD 叠加标注生成器（归一化 0.0 ~ 1.0 坐标）
# ---------------------------------------------------------------------------

def build_brain_hud_overlay(
    channel: str,
    verdict: dict[str, Any],
    *,
    roi: tuple[float, float, float, float] | None = None,
    last_transcript: str = "",
) -> dict[str, Any]:
    """根据大脑放行/拦截的工具调用生成归一化 HUD 叠加框与方向箭头。"""
    tool = verdict.get("tool", "")
    allowed = bool(verdict.get("allowed", False))
    safe = verdict.get("safe_args") or {}
    boxes: list[dict[str, Any]] = []
    points: list[dict[str, Any]] = []
    arrows: list[dict[str, Any]] = []

    cx, cy = 0.5, 0.5
    if roi is not None:
        x1, y1, x2, y2 = roi
        cx = round((x1 + x2) * 0.5, 4)
        cy = round((y1 + y2) * 0.5, 4)
        boxes.append({
            "x": x1,
            "y": y1,
            "w": round(x2 - x1, 4),
            "h": round(y2 - y1, 4),
            "label": "LIVE ROI 监督区",
            "color": "#38bdf8",
        })

    hud_note = ""
    if not allowed:
        hud_note = f"护栏拦截 {tool}: {verdict.get('guard_note', '')}"
        boxes.append({
            "x": max(0.05, cx - 0.16),
            "y": max(0.05, cy - 0.14),
            "w": 0.32,
            "h": 0.28,
            "label": f"BLOCKED: {tool}",
            "color": "#ef4444",
        })
    elif tool == "nudge_xy":
        dx = float(safe.get("dx_mm", 0.0))
        dy = float(safe.get("dy_mm", 0.0))
        # dy 左正映射画面左偏(-x)，dx 前正映射画面上偏(-y)
        tx = max(0.08, min(0.92, cx - dy * 0.018))
        ty = max(0.08, min(0.92, cy - dx * 0.018))
        arrows.append({
            "x1": cx,
            "y1": cy,
            "x2": round(tx, 4),
            "y2": round(ty, 4),
            "label": f"XY微调 ({dx:+.1f},{dy:+.1f})mm",
            "color": "#f59e0b",
        })
        points.append({"x": round(tx, 4), "y": round(ty, 4), "label": "目标点", "color": "#22c55e"})
        hud_note = f"AI微调XY: dx={dx:+.1f}mm dy={dy:+.1f}mm | {safe.get('reason', '')}"
    elif tool == "nudge_z":
        dz = float(safe.get("dz_mm", 0.0))
        ty = max(0.08, min(0.92, cy - dz * 0.018))
        arrows.append({
            "x1": cx,
            "y1": cy,
            "x2": cx,
            "y2": round(ty, 4),
            "label": f"高度Z {dz:+.1f}mm",
            "color": "#38bdf8",
        })
        hud_note = f"AI微调高度: dz={dz:+.1f}mm | {safe.get('reason', '')}"
    elif tool == "adjust_tilt":
        deg = float(safe.get("delta_deg", 0.0))
        points.append({"x": cx, "y": cy, "label": f"倾角 {deg:+.1f}°", "color": "#a855f7"})
        hud_note = f"AI调倾角: {deg:+.1f}° | {safe.get('reason', '')}"
    elif tool == "switch_phase":
        phase = str(safe.get("phase", ""))
        boxes.append({
            "x": max(0.05, cx - 0.18),
            "y": max(0.05, cy - 0.16),
            "w": 0.36,
            "h": 0.32,
            "label": f"阶段 -> {phase}",
            "color": "#22c55e",
        })
        hud_note = f"AI建议切阶段: {phase} | {safe.get('reason', '')}"
    elif tool == "report_visual_state":
        note = str(safe.get("alignment_note", ""))
        cup_ok = bool(safe.get("cup_visible", False))
        boxes.append({
            "x": max(0.05, cx - 0.15),
            "y": max(0.05, cy - 0.15),
            "w": 0.30,
            "h": 0.30,
            "label": "目标锁定" if cup_ok else "搜寻目标",
            "color": "#22c55e" if cup_ok else "#f59e0b",
        })
        hud_note = f"AI观测: {note}" if note else last_transcript
    elif tool == "estop":
        boxes.append({
            "x": 0.06,
            "y": 0.06,
            "w": 0.88,
            "h": 0.88,
            "label": "AI 触发紧急停止 E-STOP",
            "color": "#ef4444",
        })
        hud_note = f"AI急停: {safe.get('reason', '')}"
    elif tool == "run_skill":
        hud_note = f"AI语音启动技能: {safe.get('skill_id', '')} | {safe.get('reason', '')}"
    elif tool == "stop_skill":
        hud_note = f"AI语音停止任务: {safe.get('reason', '')}"
    elif tool == "ui_action":
        hud_note = f"AI控页面: {safe.get('action', '')} -> {safe.get('target', '')}"
    elif tool == "list_skills":
        hud_note = "AI已查询指挥舱技能列表"
    else:
        hud_note = last_transcript or f"AI工具: {tool}"

    return {
        "channel": channel,
        "boxes": boxes,
        "points": points,
        "arrows": arrows,
        "hud_note": hud_note[:200],
    }


# ---------------------------------------------------------------------------
# 4. 核心桥接服务 LiveBrainBridge
# ---------------------------------------------------------------------------

class LiveBrainBridge:
    """管理单个后台视觉监督大脑会话（支持 OpenAI、Gemini Live 与本地流式视觉模型热切换与降级回退）。"""

    def __init__(
        self,
        *,
        state: HubState,
        repo_root: Path | str,
        on_estop_tool: Callable[[str], Any] | None = None,
        on_list_skills: Callable[[], dict[str, Any]] | None = None,
        on_run_skill: Callable[[str, dict[str, Any], bool], dict[str, Any]] | None = None,
        on_stop_skill: Callable[[str], dict[str, Any]] | None = None,
        on_scheduler_status: Callable[[], dict[str, Any]] | None = None,
        session_factory: Callable[[dict[str, Any]], Any] | None = None,
        default_provider: str | None = None,
        openai_base_url: str | None = None,
        local_base_url: str | None = None,
        local_streaming_url: str | None = None,
        local_asr_url: str | None = None,
        fallback_to_gemini: bool | None = None,
    ) -> None:
        self.state = state
        self.repo_root = Path(repo_root).resolve()
        self._on_estop_tool = on_estop_tool
        self._on_list_skills = on_list_skills
        self._on_run_skill = on_run_skill
        self._on_stop_skill = on_stop_skill
        self._on_scheduler_status = on_scheduler_status
        self._session_factory = session_factory  # 允许单测注入 Mock Gemini Live 会话工厂
        self._probe_mod = _load_probe_module(self.repo_root)
        self._sdk_installed = _check_genai_sdk()

        # Provider 默认配置（支持环境变量 + CLI + POST /api/brain/provider 热切换）
        env_prov = (default_provider or os.environ.get("HUB_BRAIN_PROVIDER") or "auto").strip().lower()
        if default_provider is None and not os.environ.get("HUB_BRAIN_PROVIDER"):
            # 若仅配置 OPENAI_API_KEY，自动默认选 openai；否则保持 gemini_live 兼容默认
            env_prov = "openai" if (self._has_openai_api_key() and not self._has_api_key() and session_factory is None) else "gemini_live"
        if env_prov not in SUPPORTED_PROVIDERS:
            env_prov = "gemini_live"
        raw_openai_url = (
            openai_base_url
            if openai_base_url is not None
            else (os.environ.get("OPENAI_BASE_URL") or _bp.OPENAI_DEFAULT_BASE_URL)
        )
        raw_local_url = (
            local_base_url
            if local_base_url is not None
            else (os.environ.get("HUB_LOCAL_BRAIN_URL") or os.environ.get("OV25_OPENAI_BASE_URL") or "")
        )
        raw_stream_url = (
            local_streaming_url
            if local_streaming_url is not None
            else (os.environ.get("OV25_STREAMING_BASE_URL") or "")
        )
        raw_asr_url = local_asr_url if local_asr_url is not None else (os.environ.get("LOCAL_ASR_URL") or "")
        if fallback_to_gemini is None:
            env_fb = os.environ.get("HUB_BRAIN_FALLBACK_TO_GEMINI", "true").strip().lower()
            fb_default = env_fb not in ("0", "false", "no", "off")
        else:
            fb_default = bool(fallback_to_gemini)

        self._lock = threading.RLock()
        self._running = False
        self._thread: threading.Thread | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._stop_async: asyncio.Event | None = None
        self._active_session: Any | None = None

        # 多 Provider 运行时与热切换状态
        self._configured_provider: str = env_prov
        self._requested_provider: str = env_prov
        self._active_provider: str = "gemini_live" if env_prov == "auto" else env_prov
        self._openai_base_url: str = self._safe_init_url(raw_openai_url) or _bp.OPENAI_DEFAULT_BASE_URL
        self._local_base_url: str | None = self._safe_init_url(raw_local_url)
        self._local_streaming_url: str | None = self._safe_init_url(raw_stream_url)
        self._local_asr_url: str | None = self._safe_init_url(raw_asr_url)
        self._fallback_to_gemini: bool = fb_default
        self._fallback_active: bool = False
        self._fallback_reason: str | None = None
        self._resolved_local_model: str | None = None
        self._watch_interval_s: float = 2.0
        self._local_cmd_queue: asyncio.Queue[tuple[str, bool]] | None = None
        self._local_cancel_ev: threading.Event | None = None
        self._local_active_conn: Any | None = None
        self._local_vad = _bp.PCMEnergyVAD(
            sample_rate=BRAIN_AUDIO_INPUT_RATE,
            silence_ms=_bp.DEFAULT_VAD_SILENCE_MS,
            max_fallback_bytes=MAX_LOCAL_ASR_BUFFER_BYTES,
        )
        self._streaming_client: _bp.LocalOVStreamingClient | None = None
        self._active_streaming_resp_id: str | None = None
        self._streaming_start_mono: float = 0.0
        self._consecutive_local_failures: int = 0
        self._transcript_seq: int = 0

        # 当前/最近一次运行配置与统计
        if self._active_provider == "openai":
            self._model = os.environ.get("HUB_OPENAI_MODEL", _bp.OPENAI_DEFAULT_MODEL).strip() or _bp.OPENAI_DEFAULT_MODEL
        elif _bp.is_local_provider(self._active_provider):
            self._model = _bp.LOCAL_DEFAULT_MODEL
        else:
            self._model = _GEMINI_BASE_MODELS[0]
        self._channel = "head"
        self._fps = 1.0
        self._roi: tuple[float, float, float, float] | None = None
        self._max_seconds = float(DEFAULT_AUTO_SLEEP_SECONDS)
        self._started_mono = 0.0
        self._last_activity_mono = 0.0
        self._deadline_mono = 0.0
        self._hard_deadline_mono = 0.0
        self._idle_keepalive_enabled = False
        self._reconnecting = False
        self._reconnect_count = 0
        self._tool_worker_tid: int | None = None
        self._started_at: str | None = None
        self._frames_sent = 0
        self._audio_seq = 0
        self._audio_chunks_sent = 0
        self._audio_bytes_sent = 0
        self._audio_chunks_recv = 0
        self._audio_bytes_recv = 0
        self._proxy: str | None = None
        self._last_error: str | None = None
        self._stop_reason: str | None = None
        self._connect_ms: float | None = None
        self._first_latencies: deque[float] = deque(maxlen=40)
        self._tool_latencies: deque[float] = deque(maxlen=40)
        self._frame_ingest_latencies: deque[float] = deque(maxlen=40)
        self._decode_tps_samples: deque[float] = deque(maxlen=40)
        self._asr_latencies: deque[float] = deque(maxlen=40)
        self._provider_metrics: dict[str, dict[str, Any]] = {}
        self._recent_actions: deque[dict[str, Any]] = deque(maxlen=40)
        self._recent_transcripts: deque[dict[str, Any]] = deque(maxlen=30)
        self._last_trigger = {"t": 0.0, "got_first": True, "got_tool": True}

    @staticmethod
    def _safe_init_url(raw: str) -> str | None:
        try:
            return _bp.validate_local_base_url(raw)
        except Problem:
            return None

    def set_on_estop_tool(self, callback: Callable[[str], Any] | None) -> None:
        self._on_estop_tool = callback

    def set_skill_callbacks(
        self,
        *,
        on_list_skills: Callable[[], dict[str, Any]] | None = None,
        on_run_skill: Callable[[str, dict[str, Any], bool], dict[str, Any]] | None = None,
        on_stop_skill: Callable[[str], dict[str, Any]] | None = None,
        on_scheduler_status: Callable[[], dict[str, Any]] | None = None,
    ) -> None:
        """注入调度器技能查询/启动/优雅停机回调，使 AI 大脑可通过语音或文本控制指挥舱任务。"""
        self._on_list_skills = on_list_skills
        self._on_run_skill = on_run_skill
        self._on_stop_skill = on_stop_skill
        if on_scheduler_status is not None:
            self._on_scheduler_status = on_scheduler_status

    def switch_channel(self, channel: str | None) -> dict[str, Any]:
        """运行中无缝热切换视觉监督通道（如 head <-> left_wrist），不断麦、不重连大脑会话。"""
        ch = validate_safe_id(channel or "head", "channel", is_channel=True)
        with self._lock:
            prev = self._channel
            self._channel = ch
            running = self._running
        if prev != ch:
            self._touch_activity("switch_channel")
            self.state.record_system_event(
                level="info",
                title=f"Live 大脑视角已切换：{prev} → {ch}",
                reason="运行中热切换视频输入通道（语音连接保持不断）。" if running else "已更新默认监督通道。",
                source="brain",
            )
            self.state.publish("brain", self.get_status())
        return {"ok": True, "prev_channel": prev, "channel": ch, "running": running, "brain": self.get_status()}

    def _has_running_job(self) -> bool:
        if self._on_scheduler_status is None:
            return False
        try:
            st = self._on_scheduler_status()
            return bool(isinstance(st, dict) and st.get("running_job"))
        except Exception:
            return False

    def _touch_activity(self, reason: str = "", *, min_extend_s: float | None = None) -> None:
        """在启用活跃续期时顺延空闲休眠截止线（受硬顶保护，避免交互或任务进行中意外断麦）。"""
        now = time.monotonic()
        with self._lock:
            self._last_activity_mono = now
            if not self._running or not self._idle_keepalive_enabled:
                return
            extend_s = float(min_extend_s) if min_extend_s is not None else float(self._max_seconds)
            candidate = now + max(10.0, extend_s)
            if self._hard_deadline_mono > 0:
                candidate = min(candidate, self._hard_deadline_mono)
            if candidate > self._deadline_mono:
                self._deadline_mono = candidate

    def _current_deadline(self) -> float:
        has_job = self._has_running_job()
        now = time.monotonic()
        with self._lock:
            if self._running and self._idle_keepalive_enabled and has_job:
                # 任务运行期间至少保持 90s 缓冲，避免运行到一半大脑突然休眠
                floor_dl = now + min(90.0, max(30.0, self._max_seconds))
                if self._hard_deadline_mono > 0:
                    floor_dl = min(floor_dl, self._hard_deadline_mono)
                if floor_dl > self._deadline_mono:
                    self._deadline_mono = floor_dl
            if self._deadline_mono > 0:
                return self._deadline_mono
            if self._started_mono > 0:
                return self._started_mono + self._max_seconds
            return now

    @staticmethod
    def _has_api_key() -> bool:
        return bool(os.environ.get("GEMINI_API_KEY", "").strip())

    @staticmethod
    def _has_openai_api_key() -> bool:
        return bool(os.environ.get("OPENAI_API_KEY", "").strip())

    @staticmethod
    def _get_openai_api_key() -> str:
        return os.environ.get("OPENAI_API_KEY", "").strip()

    def _build_tools_and_guard(self) -> tuple[list[Any], Any]:
        commander_tools = _build_hub_commander_tools()
        if (
            self._probe_mod is not None
            and hasattr(self._probe_mod, "build_default_latte_tools")
            and hasattr(self._probe_mod, "SafetyActionGuard")
        ):
            base_tools = list(self._probe_mod.build_default_latte_tools())
            existing = {t.name for t in base_tools}
            tools = base_tools + [t for t in commander_tools if t.name not in existing]
            return tools, self._probe_mod.SafetyActionGuard(tools)
        base_tools = _build_fallback_tools()
        existing = {t.name for t in base_tools}
        tools = base_tools + [t for t in commander_tools if t.name not in existing]
        return tools, FallbackSafetyGuard(tools)

    def _build_system_instruction(self) -> str:
        """动态拼接当前可用技能清单到系统提示词，确保语音准确命中正确 skill_id。"""
        base = DEFAULT_SYSTEM_INSTRUCTION
        if self._on_list_skills is None:
            return base
        try:
            payload = self._on_list_skills() or {}
            skills = payload.get("skills") or []
            lines: list[str] = []
            for sk in skills:
                if not isinstance(sk, dict):
                    continue
                sid = sk.get("id", "")
                name = sk.get("name", sid)
                en = "可用" if sk.get("enabled", True) else "当前禁用"
                hw = "真机需二次确认" if sk.get("requires_real_hardware") else "零风险可直接启动"
                lines.append(f"- {sid}: {name} [{en} | {hw}]")
            if lines:
                return base + "\n\n当前指挥舱注册技能清单：\n" + "\n".join(lines)
        except Exception:
            pass
        return base

    def _gemini_ready(self) -> bool:
        return bool(self._session_factory is not None or (self._sdk_installed and self._has_api_key()))

    def _openai_ready(self) -> bool:
        return self._has_openai_api_key()

    def _effective_local_url(self, provider: str) -> str | None:
        if _bp.is_local_streaming_provider(provider):
            return self._local_streaming_url or self._local_base_url
        return self._local_base_url or self._local_streaming_url

    def _safe_skill_ids_for_local(self) -> list[str]:
        if self._on_list_skills is None:
            return []
        out: list[str] = []
        try:
            for sk in (self._on_list_skills() or {}).get("skills") or []:
                if not isinstance(sk, dict):
                    continue
                sid = str(sk.get("id") or "").strip()
                if not sid or sid.startswith(("real_", "hw_")) or sk.get("requires_real_hardware"):
                    continue
                if sk.get("enabled", True):
                    out.append(sid)
        except Exception:
            pass
        return out

    def _next_transcript_seq_locked(self) -> int:
        self._transcript_seq += 1
        return self._transcript_seq

    def _record_provider_metric(self, provider: str, *, first_ms: float | None = None, tps: float | None = None) -> None:
        with self._lock:
            slot = self._provider_metrics.setdefault(
                provider,
                {"requests": 0, "ttft_samples_ms": [], "tps_samples": []},
            )
            slot["requests"] += 1
            if first_ms is not None:
                slot["ttft_samples_ms"].append(round(float(first_ms), 1))
                if len(slot["ttft_samples_ms"]) > 30:
                    del slot["ttft_samples_ms"][:-30]
            if tps is not None:
                slot["tps_samples"].append(round(float(tps), 1))
                if len(slot["tps_samples"]) > 30:
                    del slot["tps_samples"][:-30]

    def configure_provider(self, body: dict[str, Any] | None = None) -> dict[str, Any]:
        """热更新默认大脑 Provider、本地端点 URL、ASR 地址与自动回退策略（无需重启服务）。"""
        cfg = body if isinstance(body, dict) else {}
        restart_if_running = bool(cfg.get("restart_if_running", False))
        do_probe = bool(cfg.get("probe", False))

        with self._lock:
            was_running = self._running
            prev_opts = {
                "channel": self._channel,
                "fps": self._fps,
                "roi": list(self._roi) if self._roi else None,
                "max_seconds": self._max_seconds,
                "watch_interval_s": self._watch_interval_s,
            }

            if "provider" in cfg and cfg["provider"] is not None:
                prov = str(cfg["provider"]).strip().lower()
                if prov not in SUPPORTED_PROVIDERS:
                    raise Problem(400, f"不支持的 provider {prov!r}，允许列表: {list(SUPPORTED_PROVIDERS)}")
                self._configured_provider = prov
                if not was_running:
                    self._requested_provider = prov
                    self._active_provider = "gemini_live" if prov == "auto" else prov

            if "openai_base_url" in cfg:
                self._openai_base_url = (
                    _bp.validate_local_base_url(cfg["openai_base_url"], field_name="openai_base_url")
                    or _bp.OPENAI_DEFAULT_BASE_URL
                )
            if "local_base_url" in cfg:
                self._local_base_url = _bp.validate_local_base_url(cfg["local_base_url"], field_name="local_base_url")
            if "local_streaming_url" in cfg:
                self._local_streaming_url = _bp.validate_local_base_url(
                    cfg["local_streaming_url"], field_name="local_streaming_url"
                )
            if "local_asr_url" in cfg:
                self._local_asr_url = _bp.validate_local_base_url(cfg["local_asr_url"], field_name="local_asr_url")
                self._local_vad.reset()
            if "fallback_to_gemini" in cfg and cfg["fallback_to_gemini"] is not None:
                if not isinstance(cfg["fallback_to_gemini"], bool):
                    raise Problem(400, "fallback_to_gemini 必须为布尔值")
                self._fallback_to_gemini = cfg["fallback_to_gemini"]
            if "watch_interval_s" in cfg and cfg["watch_interval_s"] is not None:
                try:
                    wi = float(cfg["watch_interval_s"])
                except (TypeError, ValueError):
                    raise Problem(400, "watch_interval_s 必须为数值") from None
                if not math.isfinite(wi) or not (0.2 <= wi <= 30.0):
                    raise Problem(400, "watch_interval_s 必须在 [0.2, 30.0] 秒范围内")
                self._watch_interval_s = round(wi, 2)
            if "model" in cfg and cfg["model"]:
                mdl = str(cfg["model"]).strip()
                if (
                    mdl not in ALLOWED_BRAIN_MODELS
                    and not _bp.is_local_provider(self._configured_provider)
                    and self._configured_provider != "openai"
                ):
                    raise Problem(400, f"不支持的模型 {mdl!r}，允许列表: {list(SUPPORTED_BRAIN_MODELS)}")
                self._model = mdl
            elif not was_running:
                if self._configured_provider == "openai":
                    if self._model not in OPENAI_BRAIN_MODELS:
                        self._model = _bp.OPENAI_DEFAULT_MODEL
                elif _bp.is_local_provider(self._configured_provider):
                    self._model = _bp.LOCAL_DEFAULT_MODEL
                elif self._configured_provider == "gemini_live" and self._model not in _GEMINI_BASE_MODELS:
                    self._model = _GEMINI_BASE_MODELS[0]

            target_prov = self._configured_provider
            probe_url = self._effective_local_url(
                "local_ov25_streaming" if _bp.is_local_streaming_provider(target_prov) else "local_ov25_openai"
            )
            probe_openai_url = self._openai_base_url
            probe_asr_url = self._local_asr_url

        probe_res: dict[str, Any] | None = None
        if do_probe:
            if target_prov == "openai" and self._has_openai_api_key():
                probe_res = _bp.probe_local_endpoint(
                    probe_openai_url,
                    provider_kind="openai",
                    api_key=self._get_openai_api_key(),
                    use_proxy=True,
                )
            elif probe_url:
                probe_res = _bp.probe_local_endpoint(
                    probe_url,
                    provider_kind="local_ov25_streaming" if _bp.is_local_streaming_provider(target_prov) else "local_ov25_openai",
                )
            if probe_asr_url:
                asr_probe = _bp.probe_local_asr(probe_asr_url)
                if probe_res is None:
                    probe_res = {
                        "ok": asr_probe["ok"],
                        "latency_ms": asr_probe.get("latency_ms"),
                        "models": [],
                        "primary_model": None,
                        "error": asr_probe.get("error"),
                        "asr": asr_probe,
                    }
                else:
                    probe_res["asr"] = asr_probe

        restarted = False
        if restart_if_running and was_running:
            self.stop(reason=f"热切换大脑 Provider 至 {target_prov}")
            self.start({
                "provider": target_prov,
                "channel": prev_opts["channel"],
                "fps": prev_opts["fps"],
                "roi": prev_opts["roi"],
                "max_seconds": prev_opts["max_seconds"],
                "watch_interval_s": prev_opts["watch_interval_s"],
            })
            restarted = True

        status = self.get_status()
        self.state.publish("brain", status)
        return {"ok": True, "restarted": restarted, "probe": probe_res, "brain": status}

    def get_status(self) -> dict[str, Any]:
        api_key_ok = self._has_api_key()
        openai_key_ok = self._has_openai_api_key()
        cur_deadline = self._current_deadline()
        with self._lock:
            running = self._running
            remaining = 0.0
            if running and self._started_mono > 0:
                remaining = max(0.0, round(cur_deadline - time.monotonic(), 1))
            first_list = list(self._first_latencies)
            tool_list = list(self._tool_latencies)
            ingest_list = list(self._frame_ingest_latencies)
            tps_list = list(self._decode_tps_samples)
            asr_list = list(self._asr_latencies)
            active_prov = self._active_provider
            local_ep = self._effective_local_url(active_prov if _bp.is_local_provider(active_prov) else "local_ov25_openai")
            local_configured = bool(self._local_base_url or self._local_streaming_url)
            asr_configured = bool(self._local_asr_url) or (active_prov == "openai" and openai_key_ok)
            voice_supported = (active_prov == "gemini_live") or asr_configured
            needs_browser_tts = active_prov != "gemini_live"
            vad_state = self._local_vad.snapshot_state()
            gemini_ok = bool((self._sdk_installed and api_key_ok) or self._session_factory is not None)
            available = gemini_ok or openai_key_ok or local_configured

            provider_summary: dict[str, Any] = {}
            for pname, pdata in self._provider_metrics.items():
                tsamps = pdata.get("ttft_samples_ms") or []
                tps_s = pdata.get("tps_samples") or []
                provider_summary[pname] = {
                    "requests": pdata.get("requests", 0),
                    "ttft_ms_p50": round(statistics.median(tsamps), 1) if tsamps else None,
                    "decode_tps_p50": round(statistics.median(tps_s), 1) if tps_s else None,
                }

            return {
                "available": available,
                "sdk_installed": self._sdk_installed,
                "api_key_configured": api_key_ok,
                "openai_api_key_configured": openai_key_ok,
                "openai_base_url": self._openai_base_url,
                "running": running,
                "provider": active_prov,
                "configured_provider": self._configured_provider,
                "requested_provider": self._requested_provider,
                "supported_providers": list(SUPPORTED_PROVIDERS),
                "fallback_to_gemini": self._fallback_to_gemini,
                "fallback_active": self._fallback_active,
                "fallback_reason": self._fallback_reason,
                "local_endpoint": local_ep,
                "local_streaming_endpoint": self._local_streaming_url,
                "local_asr_endpoint": self._local_asr_url,
                "local_endpoint_configured": local_configured,
                "voice_supported": voice_supported,
                "needs_browser_tts": needs_browser_tts,
                "asr_configured": asr_configured,
                "vad": vad_state,
                "model": self._model,
                "resolved_local_model": self._resolved_local_model,
                "supported_models": list(SUPPORTED_BRAIN_MODELS),
                "openai_models": list(OPENAI_BRAIN_MODELS),
                "gemini_models": list(_GEMINI_BASE_MODELS),
                "local_models": list(LOCAL_BRAIN_MODELS),
                "channel": self._channel,
                "fps": self._fps,
                "watch_interval_s": self._watch_interval_s,
                "roi": list(self._roi) if self._roi else None,
                "max_seconds": int(self._max_seconds),
                "remaining_seconds": remaining,
                "idle_keepalive": self._idle_keepalive_enabled,
                "reconnecting": self._reconnecting,
                "reconnect_count": self._reconnect_count,
                "started_at": self._started_at,
                "frames_sent": self._frames_sent,
                "voice_enabled": voice_supported,
                "audio_input_rate": BRAIN_AUDIO_INPUT_RATE,
                "audio_output_rate": BRAIN_AUDIO_OUTPUT_RATE,
                "audio_chunks_sent": self._audio_chunks_sent,
                "audio_bytes_sent": self._audio_bytes_sent,
                "audio_chunks_recv": self._audio_chunks_recv,
                "audio_bytes_recv": self._audio_bytes_recv,
                "proxy": self._proxy,
                "last_error": self._last_error,
                "stop_reason": self._stop_reason,
                "latencies": {
                    "connect_ms": self._connect_ms,
                    "first_response_ms_p50": round(statistics.median(first_list), 1) if first_list else None,
                    "tool_call_ms_p50": round(statistics.median(tool_list), 1) if tool_list else None,
                    "frame_ingest_ms_p50": round(statistics.median(ingest_list), 1) if ingest_list else None,
                    "decode_tps_p50": round(statistics.median(tps_list), 1) if tps_list else None,
                    "asr_ms_p50": round(statistics.median(asr_list), 1) if asr_list else None,
                    "samples_ms": [round(x, 1) for x in first_list[-12:]],
                    "provider_summary": provider_summary,
                },
                "last_latency_ms": (
                    round(first_list[-1], 1)
                    if first_list
                    else (round(tool_list[-1], 1) if tool_list else self._connect_ms)
                ),
                "recent_actions": list(self._recent_actions),
                "recent_transcripts": list(self._recent_transcripts),
            }

    def start(self, body: dict[str, Any] | None = None) -> dict[str, Any]:
        cfg = body if isinstance(body, dict) else {}

        # 1. 解析 Provider、端点 URL 与自动回退开关
        raw_model = str(cfg.get("model") or "").strip()
        raw_provider = str(cfg.get("provider") or "").strip().lower()
        if not raw_provider:
            if raw_model in OPENAI_BRAIN_MODELS:
                requested_provider = "openai"
            elif raw_model in LOCAL_BRAIN_MODELS:
                requested_provider = "local_ov25_openai"
            else:
                requested_provider = self._configured_provider
        else:
            if raw_provider not in SUPPORTED_PROVIDERS:
                raise Problem(400, f"不支持的 provider {raw_provider!r}，允许列表: {list(SUPPORTED_PROVIDERS)}")
            requested_provider = raw_provider

        openai_base_url = (
            _bp.validate_local_base_url(cfg["openai_base_url"], field_name="openai_base_url") or _bp.OPENAI_DEFAULT_BASE_URL
            if "openai_base_url" in cfg
            else self._openai_base_url
        )
        local_base_url = (
            _bp.validate_local_base_url(cfg["local_base_url"], field_name="local_base_url")
            if "local_base_url" in cfg
            else self._local_base_url
        )
        local_streaming_url = (
            _bp.validate_local_base_url(cfg["local_streaming_url"], field_name="local_streaming_url")
            if "local_streaming_url" in cfg
            else self._local_streaming_url
        )
        local_asr_url = (
            _bp.validate_local_base_url(cfg["local_asr_url"], field_name="local_asr_url")
            if "local_asr_url" in cfg
            else self._local_asr_url
        )
        if "fallback_to_gemini" in cfg and cfg["fallback_to_gemini"] is not None:
            if not isinstance(cfg["fallback_to_gemini"], bool):
                raise Problem(400, "fallback_to_gemini 必须为布尔值")
            fallback_to_gemini = cfg["fallback_to_gemini"]
        else:
            fallback_to_gemini = self._fallback_to_gemini

        channel = validate_safe_id(cfg.get("channel") or "head", "channel", is_channel=True)

        raw_fps = cfg.get("fps", 1.0)
        try:
            fps = float(raw_fps)
        except (TypeError, ValueError):
            raise Problem(400, "fps 必须为数值") from None
        max_fps = 6.0 if requested_provider != "gemini_live" else 3.0
        if not math.isfinite(fps) or not (0.2 <= fps <= max_fps):
            raise Problem(400, f"fps 必须在 [0.2, {max_fps}] 范围内")

        raw_max_s = cfg.get("max_seconds", DEFAULT_AUTO_SLEEP_SECONDS)
        try:
            max_seconds = float(raw_max_s)
        except (TypeError, ValueError):
            raise Problem(400, "max_seconds 必须为数值") from None
        if not math.isfinite(max_seconds) or not (2.0 <= max_seconds <= 1800.0):
            raise Problem(400, "max_seconds 必须在 [2, 1800] 秒范围内")

        if "idle_keepalive" in cfg and cfg["idle_keepalive"] is not None:
            idle_keepalive = bool(cfg["idle_keepalive"])
        else:
            # 正常运行时（>=60s）自动启用活跃续期防中途断麦；短时长（如自动化测试 2.5s）保持严格硬超时
            idle_keepalive = max_seconds >= 60.0

        raw_watch = cfg.get("watch_interval_s", self._watch_interval_s)
        try:
            watch_interval_s = float(raw_watch)
        except (TypeError, ValueError):
            raise Problem(400, "watch_interval_s 必须为数值") from None
        if not math.isfinite(watch_interval_s) or not (0.2 <= watch_interval_s <= 30.0):
            raise Problem(400, "watch_interval_s 必须在 [0.2, 30.0] 秒范围内")

        roi = parse_roi_spec(cfg.get("roi"))
        initial_prompt = str(cfg.get("prompt") or "").strip()[:500] or None
        thinking_level = str(cfg.get("thinking_level") or "").strip().lower() or None

        # 2. 决议实际 Provider（含 auto 1.5s 探活与本地不可达自动降级回退 gemini_live）
        active_provider = requested_provider
        fallback_active = False
        fallback_reason: str | None = None
        probe_connect_ms: float | None = None
        resolved_local_model: str | None = None
        chosen_local_url: str | None = None

        if requested_provider in ("auto", "local_openai", "local_streaming", "local_ov25_openai", "local_ov25_streaming"):
            if requested_provider == "auto":
                candidate_prov = "local_ov25_openai" if local_base_url else (
                    "local_ov25_streaming" if local_streaming_url else "local_ov25_openai"
                )
            else:
                candidate_prov = requested_provider
            chosen_local_url = (
                (local_streaming_url or local_base_url)
                if _bp.is_local_streaming_provider(candidate_prov)
                else (local_base_url or local_streaming_url)
            )
            if chosen_local_url:
                probe = _bp.probe_local_endpoint(
                    chosen_local_url,
                    provider_kind=candidate_prov,
                    timeout=_bp.DEFAULT_PROBE_TIMEOUT_S,
                )
            else:
                probe = {"ok": False, "error": "未配置本地推理端点 URL (HUB_LOCAL_BRAIN_URL / local_base_url)"}

            if probe.get("ok"):
                active_provider = candidate_prov
                probe_connect_ms = probe.get("latency_ms")
                resolved_local_model = probe.get("primary_model") or _bp.LOCAL_DEFAULT_MODEL
            else:
                err_detail = str(probe.get("error") or "本地端点探测失败")
                if requested_provider == "auto" and self._openai_ready():
                    active_provider = "openai"
                    fallback_active = bool(chosen_local_url)
                    fallback_reason = (
                        f"本地端点 ({chosen_local_url}) 不可达: {err_detail}，已自动切换 openai"
                        if chosen_local_url
                        else None
                    )
                elif fallback_to_gemini and self._gemini_ready():
                    active_provider = "gemini_live"
                    fallback_active = True
                    fallback_reason = f"本地端点 ({chosen_local_url or '未配置'}) 不可达: {err_detail}，已自动回退 gemini_live"
                else:
                    with self._lock:
                        self._last_error = f"本地 Provider ({candidate_prov}) 探测失败: {err_detail}"
                    raise Problem(
                        503,
                        f"本地视觉服务不可达 ({err_detail})，且未配置可用的云端回退（请启动本地 vLLM/Ollama，或配置 OPENAI_API_KEY / GEMINI_API_KEY）",
                        extra={
                            "provider": candidate_prov,
                            "local_endpoint": chosen_local_url,
                            "api_key_configured": self._has_api_key(),
                            "openai_api_key_configured": self._has_openai_api_key(),
                            "fallback_to_gemini": fallback_to_gemini,
                        },
                    )

        # 3. 校验最终模型名与云端凭证
        if active_provider == "openai":
            if not self._has_openai_api_key():
                with self._lock:
                    self._last_error = "未检测到环境变量 OPENAI_API_KEY，请在服务端启动终端配置后重试"
                raise Problem(
                    400,
                    "未配置环境变量 OPENAI_API_KEY（已安全降级，不中断中控台其他功能）",
                    extra={"openai_api_key_configured": False, "provider": "openai"},
                )
            model = (
                raw_model
                if (raw_model and raw_model not in _GEMINI_BASE_MODELS and raw_model not in LOCAL_BRAIN_MODELS)
                else (
                    self._model
                    if (self._model and self._model not in _GEMINI_BASE_MODELS and self._model not in LOCAL_BRAIN_MODELS)
                    else _bp.OPENAI_DEFAULT_MODEL
                )
            )
            chosen_local_url = openai_base_url
            resolved_local_model = model
        elif active_provider == "gemini_live":
            model = raw_model if (raw_model and raw_model not in LOCAL_BRAIN_MODELS and raw_model not in OPENAI_BRAIN_MODELS) else (
                self._model if (self._model not in LOCAL_BRAIN_MODELS and self._model not in OPENAI_BRAIN_MODELS) else _GEMINI_BASE_MODELS[0]
            )
            if model not in ALLOWED_BRAIN_MODELS or model in LOCAL_BRAIN_MODELS or model in OPENAI_BRAIN_MODELS:
                raise Problem(400, f"Gemini Live 不支持模型 {model!r}，允许列表: {list(_GEMINI_BASE_MODELS)}")
            if self._session_factory is None:
                if not self._sdk_installed:
                    with self._lock:
                        self._last_error = "未安装 google-genai SDK，请先 pip install google-genai"
                    raise Problem(
                        503,
                        "当前 Python 环境未安装 google-genai SDK，Gemini Live 不可用（可改用无需额外 SDK 的 openai 或 local_openai 引擎）",
                        extra={"api_key_configured": self._has_api_key(), "sdk_installed": False},
                    )
                if not self._has_api_key():
                    with self._lock:
                        self._last_error = "未检测到环境变量 GEMINI_API_KEY，请在服务端启动终端配置后重试"
                    raise Problem(
                        400,
                        "未配置环境变量 GEMINI_API_KEY（已安全降级，不中断中控台其他功能）",
                        extra={"api_key_configured": False, "sdk_installed": self._sdk_installed},
                    )
        else:
            model = raw_model or _bp.LOCAL_DEFAULT_MODEL
            if model in _GEMINI_BASE_MODELS or model in OPENAI_BRAIN_MODELS:
                model = _bp.LOCAL_DEFAULT_MODEL
            resolved_local_model = resolved_local_model or model

        with self._lock:
            if self._running:
                raise Problem(409, "Live 视觉监督大脑已在运行中，请先停止后再重新配置启动")
            self._running = True
            self._requested_provider = requested_provider
            self._active_provider = active_provider
            self._fallback_to_gemini = fallback_to_gemini
            self._fallback_active = fallback_active
            self._fallback_reason = fallback_reason
            self._openai_base_url = openai_base_url
            if local_base_url is not None:
                self._local_base_url = local_base_url
            if local_streaming_url is not None:
                self._local_streaming_url = local_streaming_url
            if local_asr_url is not None:
                self._local_asr_url = local_asr_url
            self._resolved_local_model = resolved_local_model
            self._watch_interval_s = round(watch_interval_s, 2)
            self._model = model
            self._channel = channel
            self._fps = round(fps, 2)
            self._roi = roi
            self._max_seconds = max_seconds
            now_mono = time.monotonic()
            self._started_mono = now_mono
            self._last_activity_mono = now_mono
            self._idle_keepalive_enabled = idle_keepalive
            self._deadline_mono = now_mono + max_seconds
            self._hard_deadline_mono = (
                now_mono + max(max_seconds * 3.0, 3600.0)
                if idle_keepalive
                else (now_mono + max_seconds)
            )
            self._reconnecting = False
            self._reconnect_count = 0
            self._started_at = _now_iso()
            self._frames_sent = 0
            self._audio_seq = 0
            self._audio_chunks_sent = 0
            self._audio_bytes_sent = 0
            self._audio_chunks_recv = 0
            self._audio_bytes_recv = 0
            self._last_error = None
            self._stop_reason = None
            self._connect_ms = probe_connect_ms
            self._consecutive_local_failures = 0
            self._local_vad.reset()
            self._active_streaming_resp_id = None
            self._first_latencies.clear()
            self._tool_latencies.clear()
            self._frame_ingest_latencies.clear()
            self._decode_tps_samples.clear()
            self._asr_latencies.clear()

        ready_ev = threading.Event()
        run_opts = {
            "provider": active_provider,
            "requested_provider": requested_provider,
            "model": model,
            "resolved_local_model": resolved_local_model,
            "local_base_url": chosen_local_url,
            "fallback_to_gemini": fallback_to_gemini,
            "channel": channel,
            "fps": fps,
            "watch_interval_s": watch_interval_s,
            "roi": roi,
            "max_seconds": max_seconds,
            "prompt": initial_prompt,
            "thinking_level": thinking_level,
            "ready_ev": ready_ev,
        }
        worker = threading.Thread(
            target=self._thread_main,
            args=(run_opts,),
            name=f"hub-live-brain-{active_provider}-{channel}",
            daemon=True,
        )
        with self._lock:
            self._thread = worker
        worker.start()
        if active_provider == "openai" or _bp.is_local_openai_provider(active_provider):
            ready_ev.wait(timeout=0.35)

        if fallback_active and fallback_reason:
            self.state.record_system_event(
                level="warn",
                title=f"本地视觉端点不可达，已自动降级回退 {active_provider}",
                reason=fallback_reason,
                hint="如需使用本地推理加速，请先确认本地 vLLM / Ollama 服务已启动后再切回本地引擎。",
                source="brain",
            )

        self.state.record_system_event(
            level="info",
            title=f"Live 视觉大脑已启动 ({active_provider} / {model})",
            reason=(
                f"监督通道={channel} | {fps} fps | "
                + (
                    f"空闲防空烧={int(max_seconds)}s（对话/任务活跃时自动续期）"
                    if idle_keepalive
                    else f"防空烧自动休眠={int(max_seconds)}s"
                )
            ),
            source="brain",
        )
        status = self.get_status()
        self.state.publish("brain", status)
        return {"ok": True, "brain": status}

    def _abort_active_http_conn(self) -> None:
        with self._lock:
            conn = self._local_active_conn
            self._local_active_conn = None
        if conn is not None:
            try:
                sock = getattr(conn, "sock", None)
                if sock is not None:
                    sock.close()
                conn.close()
            except Exception:
                pass

    def stop(self, reason: str = "操作员停止 Live 大脑", *, wait_timeout: float = 3.5) -> bool:
        with self._lock:
            was_running = self._running
            loop = self._loop
            stop_ev = self._stop_async
            thread = self._thread
            cancel_ev = self._local_cancel_ev
            stream_client = self._streaming_client
            if was_running:
                self._stop_reason = reason

        if cancel_ev is not None:
            cancel_ev.set()
        self._abort_active_http_conn()
        if stream_client is not None:
            try:
                stream_client.close_session()
            except Exception:
                pass
        if loop is not None and stop_ev is not None:
            try:
                loop.call_soon_threadsafe(stop_ev.set)
            except RuntimeError:
                pass
        tid_self = threading.get_ident()
        in_tool_worker = self._tool_worker_tid is not None and tid_self == self._tool_worker_tid
        if (
            wait_timeout > 0
            and thread is not None
            and thread.is_alive()
            and thread is not threading.current_thread()
            and not in_tool_worker
        ):
            thread.join(timeout=float(wait_timeout))

        with self._lock:
            self._running = False
            self._reconnecting = False
            self._active_session = None
            self._local_cmd_queue = None
            self._local_cancel_ev = None
            self._streaming_client = None
            self._active_streaming_resp_id = None
            self._local_vad.reset()

        if was_running:
            self._emit_brain_audio_clear(reason)
            self.state.record_system_event(
                level="info",
                title="Live 视觉大脑已停止",
                reason=reason,
                source="brain",
            )
            self.state.publish("brain", self.get_status())
        return was_running

    def send_audio(self, pcm_bytes: bytes, *, end_of_stream: bool = False) -> dict[str, Any]:
        """接收浏览器上行 16kHz 16-bit mono PCM 音频或 end=1 语音流结束信号。"""
        if len(pcm_bytes) > MAX_AUDIO_CHUNK_BYTES:
            raise Problem(413, f"单包音频大小 ({len(pcm_bytes)} B) 超过 {MAX_AUDIO_CHUNK_BYTES // 1024} KiB 上限")
        if not pcm_bytes and not end_of_stream:
            raise Problem(400, "PCM 音频数据不能为空（结束说话请传 ?end=1）")
        if pcm_bytes and (len(pcm_bytes) % 2 != 0):
            raise Problem(400, "16-bit mono PCM 音频字节长度必须为偶数")

        with self._lock:
            if not self._running or self._loop is None:
                raise Problem(409, "Live 视觉大脑当前未运行，请先启动后再发送语音")
            if self._active_session is None:
                if self._reconnecting:
                    return {
                        "ok": True,
                        "reconnecting": True,
                        "bytes": 0,
                        "end": bool(end_of_stream),
                        "sample_rate": BRAIN_AUDIO_INPUT_RATE,
                    }
                raise Problem(409, "Live 视觉大脑会话尚未就绪，请稍候再发送语音")
            active_prov = self._active_provider
            asr_url = self._local_asr_url
            loop = self._loop
            session = self._active_session

        # 非 Gemini Live 引擎：接入纯标准库能量 VAD（550ms 静音自动切句）+ LOCAL_ASR_URL 或 OpenAI Whisper 转写闭环
        if active_prov != "gemini_live":
            use_openai_asr = (active_prov == "openai" and not asr_url and self._has_openai_api_key())
            if not asr_url and not use_openai_asr:
                raise Problem(
                    501,
                    f"当前引擎 ({active_prov}) 无原生音频流且未配置 LOCAL_ASR_URL；"
                    "请配置 LOCAL_ASR_URL，或切换至 openai / gemini_live 启用语音输入",
                    extra={
                        "provider": active_prov,
                        "voice_supported": False,
                        "asr_configured": False,
                    },
                )
            utterances: list[bytes] = []
            with self._lock:
                if pcm_bytes:
                    self._audio_chunks_sent += 1
                    self._audio_bytes_sent += len(pcm_bytes)
                    utterances.extend(self._local_vad.feed(pcm_bytes))
                if end_of_stream:
                    flushed = self._local_vad.flush()
                    if flushed:
                        utterances.append(flushed)
                vad_state = self._local_vad.snapshot_state()

            transcripts: list[str] = []
            last_asr_ms: float | None = None
            fast_estop = False
            fast_estop_ms: float | None = None
            for utt_pcm in utterances:
                try:
                    if use_openai_asr:
                        asr_model = os.environ.get("HUB_OPENAI_ASR_MODEL", _bp.OPENAI_DEFAULT_ASR_MODEL).strip() or _bp.OPENAI_DEFAULT_ASR_MODEL
                        text_piece, piece_ms = _bp.transcribe_pcm_via_openai_asr(
                            utt_pcm,
                            api_key=self._get_openai_api_key(),
                            base_url=self._openai_base_url,
                            model=asr_model,
                            sample_rate=BRAIN_AUDIO_INPUT_RATE,
                            timeout=12.0,
                        )
                    else:
                        text_piece, piece_ms = _bp.transcribe_pcm_via_local_asr(
                            asr_url or "",
                            utt_pcm,
                            sample_rate=BRAIN_AUDIO_INPUT_RATE,
                            timeout=8.0,
                        )
                except Exception as exc:
                    raise Problem(502, f"语音 ASR 转写失败: {exc}") from None
                last_asr_ms = piece_ms
                with self._lock:
                    self._asr_latencies.append(float(piece_ms))
                if text_piece:
                    transcripts.append(text_piece)
                    self._publish_user_voice_transcript(text_piece, asr_ms=piece_ms)
                    cmd_res = self.send_command(text_piece, interrupt=True, record_user_entry=False)
                    if cmd_res.get("fast_estop"):
                        fast_estop = True
                        fast_estop_ms = cmd_res.get("fast_estop_ms")
                        break

            return {
                "ok": True,
                "bytes": len(pcm_bytes),
                "end": bool(end_of_stream),
                "sample_rate": BRAIN_AUDIO_INPUT_RATE,
                "vad_triggered": bool(utterances and not end_of_stream),
                "utterances": len(utterances),
                "vad": vad_state,
                "asr_text": " ".join(transcripts).strip(),
                "asr_ms": last_asr_ms,
                "fast_estop": fast_estop,
                "fast_estop_ms": fast_estop_ms,
            }

        fut = asyncio.run_coroutine_threadsafe(
            self._async_send_audio(session, pcm_bytes, end_of_stream=bool(end_of_stream)),
            loop,
        )
        try:
            fut.result(timeout=5.0)
        except Exception as exc:
            raise Problem(502, f"发送 Live 语音音频失败: {exc}") from None

        with self._lock:
            if pcm_bytes:
                self._audio_chunks_sent += 1
                self._audio_bytes_sent += len(pcm_bytes)
        if pcm_bytes and _bp.compute_pcm16_rms(pcm_bytes) >= 0.012:
            self._touch_activity("voice_pcm")
        return {
            "ok": True,
            "bytes": len(pcm_bytes),
            "end": bool(end_of_stream),
            "sample_rate": BRAIN_AUDIO_INPUT_RATE,
        }

    def _trigger_fast_local_estop(self, clean: str, *, record_user_entry: bool = True) -> dict[str, Any]:
        """评估报告 7.1 安全铁律：<5ms 本地急停关键词硬直通，不等大模型响应！"""
        t0 = time.monotonic()
        with self._lock:
            active_prov = self._active_provider
            channel = self._channel
            roi = self._roi
            cancel_ev = self._local_cancel_ev
            stream_client = self._streaming_client
            active_rid = self._active_streaming_resp_id

        if cancel_ev is not None:
            cancel_ev.set()
        self._abort_active_http_conn()
        if stream_client is not None and active_rid:
            stream_client.cancel_response(active_rid)

        self._emit_brain_audio_clear("fast_estop")
        delta = self.state.apply_control_delta(
            estop=True,
            source=f"fast_estop:{active_prov}",
            reason=f"本地急停直通: {clean}",
        )
        fast_ms = round((time.monotonic() - t0) * 1000.0, 2)

        verdict = {
            "tool": "estop",
            "allowed": True,
            "raw_args": {"reason": clean},
            "safe_args": {"reason": clean},
            "guard_note": f"本地急停关键词硬直通 ({fast_ms:.2f}ms，不等待大模型)",
            "latency_ms": fast_ms,
            "time": _now_iso(),
            "ts": round(time.time(), 3),
            "summary": f"{{\"reason\": {json.dumps(clean, ensure_ascii=False)}}} · 本地急停关键词硬直通 ({fast_ms:.2f}ms)",
        }
        user_entry = {
            "role": "user",
            "text": clean,
            "interrupt": True,
            "time": _now_iso(),
            "ts": round(time.time(), 3),
        }
        ack_entry = {
            "role": "assistant",
            "text": f"已通过本地硬直通立即执行紧急停止 E-STOP（耗时 {fast_ms:.1f} ms）。",
            "time": _now_iso(),
            "ts": round(time.time(), 3),
        }
        with self._lock:
            self._recent_actions.append(verdict)
            self._tool_latencies.append(fast_ms)
            user_entry["provider"] = active_prov
            ack_entry["provider"] = active_prov
            if record_user_entry:
                user_entry["seq"] = self._next_transcript_seq_locked()
                self._recent_transcripts.append(user_entry)
            ack_entry["seq"] = self._next_transcript_seq_locked()
            self._recent_transcripts.append(ack_entry)

        self.state.set_overlay(channel, build_brain_hud_overlay(channel, verdict, roi=roi))
        self.state.record_system_event(
            level="estop",
            title=f"本地急停硬直通生效 ({fast_ms:.1f}ms)",
            reason=clean,
            hint="已绕过大模型直接冻结控制偏置并触发调度器急停。",
            source="brain",
        )
        if self._on_estop_tool is not None:
            try:
                self._on_estop_tool(f"本地急停直通: {clean}")
            except Exception:
                pass
        status = self.get_status()
        self.state.publish("brain", status)
        return {
            "ok": True,
            "fast_estop": True,
            "fast_estop_ms": fast_ms,
            "control_delta": delta,
            "entry": user_entry,
            "brain": status,
        }

    def send_command(self, text: str, *, interrupt: bool = True, record_user_entry: bool = True) -> dict[str, Any]:
        clean = str(text or "").strip()
        if not clean:
            raise Problem(400, "指令文本不能为空")
        if len(clean) > 500:
            raise Problem(400, "单条指令不得超过 500 字")

        with self._lock:
            if not self._running or self._loop is None or self._active_session is None:
                raise Problem(409, "Live 视觉大脑当前未运行，请先启动后再发送指令")
            active_prov = self._active_provider
            loop = self._loop
            session = self._active_session
            cmd_q = self._local_cmd_queue
            cancel_ev = self._local_cancel_ev
            stream_client = self._streaming_client
            active_rid = self._active_streaming_resp_id
            stream_t0 = self._streaming_start_mono

        # 最高优先级安全锁：任何 Provider 下命中急停关键词均 <5ms 本地硬直通，不等大模型！
        if _bp.is_fast_estop_text(clean):
            return self._trigger_fast_local_estop(clean, record_user_entry=record_user_entry)

        self._touch_activity("user_command")
        if interrupt:
            self._emit_brain_audio_clear("user_interrupt")

        if active_prov == "gemini_live":
            fut = asyncio.run_coroutine_threadsafe(
                self._async_send_prompt(session, clean, interrupt=bool(interrupt)),
                loop,
            )
            try:
                fut.result(timeout=5.0)
            except Exception as exc:
                raise Problem(502, f"发送 Live 打断指令失败: {exc}") from None
        elif active_prov == "openai" or _bp.is_local_openai_provider(active_prov):
            if interrupt and cancel_ev is not None:
                cancel_ev.set()
            if cmd_q is None:
                raise Problem(409, "视觉引擎指令队列尚未就绪")
            try:
                loop.call_soon_threadsafe(cmd_q.put_nowait, (clean, bool(interrupt)))
            except Exception as exc:
                raise Problem(502, f"投递视觉指令失败: {exc}") from None
        elif _bp.is_local_streaming_provider(active_prov):
            if stream_client is None:
                raise Problem(409, "ov-streaming 会话尚未就绪")
            if interrupt and active_rid:
                stream_client.cancel_response(active_rid)
            self._last_trigger["t"] = time.monotonic()
            self._last_trigger["got_first"] = False
            self._last_trigger["got_tool"] = False
            rel_ts = max(0.0, time.monotonic() - stream_t0) if stream_t0 > 0 else 0.0
            try:
                stream_client.push_text_message(clean, timestamp_sec=rel_ts)
            except Exception as exc:
                raise Problem(502, f"发送 ov-streaming 文本指令失败: {exc}") from None

        entry = {
            "role": "user",
            "text": clean,
            "interrupt": bool(interrupt),
            "provider": active_prov,
            "time": _now_iso(),
            "ts": round(time.time(), 3),
        }
        if record_user_entry:
            with self._lock:
                entry["seq"] = self._next_transcript_seq_locked()
                self._recent_transcripts.append(entry)

        self.state.record_system_event(
            level="info",
            title=f"已发送大脑指令{'（强制打断）' if interrupt else ''} [{active_prov}]",
            reason=clean,
            source="brain",
        )
        status = self.get_status()
        self.state.publish("brain", status)
        return {"ok": True, "fast_estop": False, "entry": entry, "brain": status}

    def shutdown(self) -> None:
        self.stop(reason="中控台关闭")

    # ---- 后台 Asyncio 事件循环与多 Provider 调度 ----

    def _thread_main(self, opts: dict[str, Any]) -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        stop_ev = asyncio.Event()
        with self._lock:
            self._loop = loop
            self._stop_async = stop_ev
        try:
            loop.run_until_complete(self._run_session(opts, stop_ev))
        except Exception as exc:
            err_msg = f"{type(exc).__name__}: {exc}"
            with self._lock:
                self._last_error = err_msg
            self.state.record_system_event(
                level="warn",
                title="Live 视觉大脑连接异常退出",
                reason=err_msg[:300],
                hint="请检查模型服务地址、GEMINI_API_KEY、网络代理或改用其他 Provider。",
                source="brain",
            )
        finally:
            ready_ev = opts.get("ready_ev")
            if isinstance(ready_ev, threading.Event):
                ready_ev.set()
            with self._lock:
                self._running = False
                self._reconnecting = False
                self._active_session = None
                self._loop = None
                self._stop_async = None
                self._local_cmd_queue = None
                self._local_cancel_ev = None
                self._streaming_client = None
                self._active_streaming_resp_id = None
            try:
                pending = asyncio.all_tasks(loop)
                for task in pending:
                    task.cancel()
                if pending:
                    loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
            except Exception:
                pass
            loop.close()
            self.state.publish("brain", self.get_status())

    async def _async_send_prompt(self, session: Any, text: str, *, interrupt: bool = False) -> None:
        self._last_trigger["t"] = time.monotonic()
        self._last_trigger["got_first"] = False
        self._last_trigger["got_tool"] = False
        if interrupt:
            if self._session_factory is not None:
                await session.send_client_content(turns={"role": "user", "text": text}, turn_complete=True)
            else:
                from google.genai import types

                await session.send_client_content(
                    turns=types.Content(role="user", parts=[types.Part(text=text)]),
                    turn_complete=True,
                )
        else:
            await session.send_realtime_input(text=text)

    def _make_session_context(self, opts: dict[str, Any], tools: list[Any]) -> Any:
        if self._session_factory is not None:
            return self._session_factory(opts)
        api_key = os.environ.get("GEMINI_API_KEY", "").strip()
        if not api_key:
            raise RuntimeError("GEMINI_API_KEY 未设置")
        proxy = ensure_proxy_env()
        with self._lock:
            self._proxy = proxy
        from google import genai

        config = _build_live_config_compat(
            probe_mod=self._probe_mod,
            model=opts["model"],
            tools=tools,
            system_instruction=self._build_system_instruction(),
            thinking_level=opts.get("thinking_level"),
        )
        # 必须使用 v1beta 以兼容 Gemini Live WebSocket
        client = genai.Client(
            api_key=api_key,
            http_options={"api_version": "v1beta"},
        )
        return client.aio.live.connect(model=opts["model"], config=config)

    async def _run_session(self, opts: dict[str, Any], stop_ev: asyncio.Event) -> None:
        tools, guard = self._build_tools_and_guard()
        provider = str(opts.get("provider") or "gemini_live")
        deadline = time.monotonic() + float(opts["max_seconds"])

        if provider == "openai" or _bp.is_local_openai_provider(provider):
            fallback_reason = await self._run_local_openai_session(opts, guard, deadline, stop_ev)
        elif _bp.is_local_streaming_provider(provider):
            fallback_reason = await self._run_local_streaming_session(opts, guard, deadline, stop_ev)
        else:
            await self._run_gemini_session(opts, tools, guard, deadline, stop_ev)
            return

        # 运行时本地推理连续失败 >= 3 次：若允许回退且 Gemini 可用且未到休眠时限，无缝切换至 Gemini Live！
        if (
            fallback_reason
            and not stop_ev.is_set()
            and opts.get("fallback_to_gemini")
            and self._gemini_ready()
            and time.monotonic() < self._current_deadline() - 0.5
        ):
            gemini_model = _GEMINI_BASE_MODELS[0]
            with self._lock:
                self._active_provider = "gemini_live"
                self._model = gemini_model
                self._fallback_active = True
                self._fallback_reason = fallback_reason
                self._active_session = None
                self._local_cmd_queue = None
                self._streaming_client = None
            self.state.record_system_event(
                level="warn",
                title="本地 9B 连续异常，运行中已自动降级回退 Gemini Live",
                reason=fallback_reason,
                hint="系统已无缝切回 Google Gemini Live 保障监督不中断。",
                source="brain",
            )
            self.state.publish("brain", self.get_status())
            fb_opts = dict(opts)
            fb_opts["provider"] = "gemini_live"
            fb_opts["model"] = gemini_model
            await self._run_gemini_session(fb_opts, tools, guard, deadline, stop_ev)

    async def _run_gemini_session(
        self,
        opts: dict[str, Any],
        tools: list[Any],
        guard: Any,
        deadline: float,
        stop_ev: asyncio.Event,
    ) -> None:
        channel: str = opts["channel"]
        fps: float = opts["fps"]
        roi: tuple[float, float, float, float] | None = opts["roi"]
        max_seconds: float = opts["max_seconds"]
        initial_prompt: str | None = opts["prompt"]
        allow_auto_reconnect = self._session_factory is None
        consecutive_reconnects = 0
        max_consecutive_reconnects = 3
        first_prompt_sent = False

        while not stop_ev.is_set():
            cur_deadline = self._current_deadline()
            if time.monotonic() >= cur_deadline:
                with self._lock:
                    self._stop_reason = f"达到防空烧自动休眠时限 ({int(max_seconds)}s)"
                self.state.record_system_event(
                    level="info",
                    title="Live 视觉大脑自动休眠",
                    reason=(
                        f"已连续空闲超过 {int(max_seconds)}s（或达到单次最长运行上限），自动断开以防空烧额度。"
                        if self._idle_keepalive_enabled
                        else f"已达到最大连续运行时间 {int(max_seconds)}s，自动断开以防空烧额度。"
                    ),
                    source="brain",
                )
                stop_ev.set()
                break

            t0 = time.monotonic()
            session_opened_mono = 0.0
            try:
                async with self._make_session_context(opts, tools) as session:
                    session_opened_mono = time.monotonic()
                    conn_ms = round((session_opened_mono - t0) * 1000.0, 1)
                    with self._lock:
                        self._active_session = session
                        self._connect_ms = conn_ms
                        self._reconnecting = False
                    self.state.publish("brain", self.get_status())

                    recv_task = asyncio.create_task(self._receiver_loop(session, guard, channel, roi, stop_ev))
                    try:
                        interval = 1.0 / max(0.2, fps)
                        last_seq = -1
                        last_pushed_channel = channel
                        last_push_mono = 0.0
                        need_reconnect = False

                        while not stop_ev.is_set():
                            now = time.monotonic()
                            cur_deadline = self._current_deadline()
                            if now >= cur_deadline:
                                with self._lock:
                                    self._stop_reason = f"达到防空烧自动休眠时限 ({int(max_seconds)}s)"
                                self.state.record_system_event(
                                    level="info",
                                    title="Live 视觉大脑自动休眠",
                                    reason=(
                                        f"已连续空闲超过 {int(max_seconds)}s（或达到单次最长运行上限），自动断开以防空烧额度。"
                                        if self._idle_keepalive_enabled
                                        else f"已达到最大连续运行时间 {int(max_seconds)}s，自动断开以防空烧额度。"
                                    ),
                                    source="brain",
                                )
                                stop_ev.set()
                                break

                            # 仅在真实云端 WS 模式下，检测接收协程提前断开并触发无感重连（不干扰 Mock 单测）
                            if allow_auto_reconnect and recv_task.done():
                                need_reconnect = True
                                break

                            if allow_auto_reconnect and (now - session_opened_mono) >= 15.0:
                                consecutive_reconnects = 0

                            with self._lock:
                                active_channel = self._channel
                            if active_channel != last_pushed_channel:
                                last_seq = -1
                                last_push_mono = 0.0
                                last_pushed_channel = active_channel

                            jpeg, seq, _ = self.state.get_latest_frame(active_channel)
                            if jpeg is not None and (seq != last_seq or (now - last_push_mono) >= 3.0):
                                processed = preprocess_jpeg_for_brain(jpeg, roi=roi, max_width=640, jpeg_quality=80)
                                await asyncio.wait_for(self._send_video_frame(session, processed), timeout=8.0)
                                last_seq = seq
                                last_push_mono = now
                                with self._lock:
                                    self._frames_sent += 1
                                if not first_prompt_sent:
                                    first_prompt_sent = True
                                    prompt = initial_prompt or (
                                        f"我现在接入了机器人 {active_channel} 通道的实时画面，请你用简短中文描述观察到的目标位置，"
                                        "并调用 report_visual_state 与必要的安全微调工具。"
                                    )
                                    await self._async_send_prompt(session, prompt, interrupt=False)

                            # 短步长休眠以便毫秒级响应 stop_ev
                            sleep_target = min(interval, max(0.05, self._current_deadline() - time.monotonic()))
                            try:
                                await asyncio.wait_for(stop_ev.wait(), timeout=sleep_target)
                            except asyncio.TimeoutError:
                                pass
                    finally:
                        recv_task.cancel()
                        await asyncio.gather(recv_task, return_exceptions=True)

                if stop_ev.is_set() or not allow_auto_reconnect:
                    break
                if need_reconnect:
                    if time.monotonic() >= self._current_deadline() - 5.0:
                        break
                    consecutive_reconnects += 1
                    if consecutive_reconnects > max_consecutive_reconnects:
                        raise RuntimeError("Gemini Live 云端连接连续中断超过上限，已停止自动续接")
                    with self._lock:
                        self._active_session = None
                        self._reconnecting = True
                        self._reconnect_count += 1
                        rc = self._reconnect_count
                    self.state.record_system_event(
                        level="info",
                        title=f"Gemini Live 会话自然断开，正在自动无感续接 (第 {rc} 次)",
                        reason="云端实时连接超时或瞬断，系统将自动重建会话并保持麦克风在线。",
                        source="brain",
                    )
                    self.state.publish("brain", self.get_status())
                    try:
                        await asyncio.wait_for(stop_ev.wait(), timeout=1.2)
                    except asyncio.TimeoutError:
                        pass
                    continue
                break
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if (
                    stop_ev.is_set()
                    or not allow_auto_reconnect
                    or time.monotonic() >= self._current_deadline() - 5.0
                ):
                    raise
                if session_opened_mono > 0 and (time.monotonic() - session_opened_mono) >= 15.0:
                    consecutive_reconnects = 0
                consecutive_reconnects += 1
                if consecutive_reconnects > max_consecutive_reconnects:
                    raise
                with self._lock:
                    self._active_session = None
                    self._reconnecting = True
                    self._reconnect_count += 1
                    self._last_error = f"{type(exc).__name__}: {exc}"
                    rc = self._reconnect_count
                self.state.record_system_event(
                    level="warn",
                    title=f"Gemini Live 连接波动，正在自动续接 (第 {rc} 次)",
                    reason=str(exc)[:220],
                    source="brain",
                )
                self.state.publish("brain", self.get_status())
                try:
                    await asyncio.wait_for(stop_ev.wait(), timeout=1.5)
                except asyncio.TimeoutError:
                    pass

    def _build_local_system_prompt(self, *, mode: str = "watch", provider_label: str = "OpenAI 兼容视觉大脑") -> str:
        safe_skills = self._safe_skill_ids_for_local()
        skill_hint = f"允许启动的零风险技能仅限: {safe_skills}。" if safe_skills else "当前无额外可启动技能。"
        if mode == "watch":
            return (
                f"你是 Embodied Hub 具身指挥舱的实时视觉巡检大脑（{provider_label}）。\n"
                "严格输出 JSON（含 speech 与 tool_calls，tool_calls 最多 1 项）：\n"
                "1. speech 用 1 句简短简体中文（<=35字）客观描述目标物体、末端执行器与对齐状态；\n"
                "2. 如画面正常仅调用 report_visual_state，不要编造多余工具；\n"
                "3. 严禁擅自触发任何真机硬件技能。"
            )
        return (
            f"你是 Embodied Hub 具身指挥舱的实时视觉与调度大脑（{provider_label}）。\n"
            "严格输出 JSON（含 speech 与 tool_calls，tool_calls 最多 2 项）：\n"
            f"1. speech 用 1 句简短简体中文回复（<=35字）；{skill_hint}\n"
            "2. 严格遵守机器人右手坐标系（非屏幕左右）正负号与工具分工：\n"
            "   - 左右用 nudge_xy(dy_mm)：往左/左移为正(+dy_mm)，往右/右移为负(-dy_mm)；\n"
            "   - 前后用 nudge_xy(dx_mm)：往前/前移为正(+dx_mm)，往后/后退为负(-dx_mm)；\n"
            "   - 高度用 nudge_z(dz_mm)：抬高/上移为正(+dz_mm)，压低/下移为负(-dz_mm)；\n"
            "   - 倾角用 adjust_tilt(delta_deg)：加大倾倒为负(-delta_deg)，回正为正(+delta_deg)。\n"
            "   正负成对示例：\n"
            "   - \"往左偏10毫米，抬高5毫米\" -> {\"speech\":\"收到，左移10毫米并抬高5毫米。\",\"tool_calls\":[{\"name\":\"nudge_xy\",\"args\":{\"dy_mm\":10}},{\"name\":\"nudge_z\",\"args\":{\"dz_mm\":5}}]}\n"
            "   - \"往右偏8毫米，压低6毫米\" -> {\"speech\":\"收到，右移8毫米并压低6毫米。\",\"tool_calls\":[{\"name\":\"nudge_xy\",\"args\":{\"dy_mm\":-8}},{\"name\":\"nudge_z\",\"args\":{\"dz_mm\":-6}}]}\n"
            "   - \"往前移4毫米\" -> {\"speech\":\"收到，前移4毫米。\",\"tool_calls\":[{\"name\":\"nudge_xy\",\"args\":{\"dx_mm\":4}}]}\n"
            "   - \"往后退4毫米\" -> {\"speech\":\"收到，后退4毫米。\",\"tool_calls\":[{\"name\":\"nudge_xy\",\"args\":{\"dx_mm\":-4}}]}\n"
            "3. 严禁未经授权触发真机硬件技能（real_*）；若用户要求启动受限真机技能，必须输出 tool_calls=[] 并在 speech 明确说明拒绝，绝不擅自改启其他仿真技能。"
        )

    async def _run_local_openai_session(
        self,
        opts: dict[str, Any],
        guard: Any,
        deadline: float,
        stop_ev: asyncio.Event,
    ) -> str | None:
        """OpenAI 官方 API / 本地 OpenAI 兼容端点 SSE 真流式视觉监督与受限工具调用循环。"""
        provider_name: str = str(opts.get("provider") or "local_ov25_openai")
        is_cloud_openai = (provider_name == "openai")
        base_url: str = opts["local_base_url"] or self._openai_base_url
        model_id: str = opts["resolved_local_model"] or opts["model"]
        api_key: str | None = self._get_openai_api_key() if is_cloud_openai else None
        channel: str = opts["channel"]
        fps: float = opts["fps"]
        watch_interval: float = float(opts.get("watch_interval_s", 2.0))
        roi: tuple[float, float, float, float] | None = opts["roi"]
        max_seconds: float = opts["max_seconds"]
        initial_prompt: str | None = opts["prompt"]

        cmd_q: asyncio.Queue[tuple[str, bool]] = asyncio.Queue()
        frame_ring: deque[bytes] = deque(maxlen=2)
        with self._lock:
            self._active_session = provider_name
            self._local_cmd_queue = cmd_q
            self._consecutive_local_failures = 0
        ready_ev = opts.get("ready_ev")
        if isinstance(ready_ev, threading.Event):
            ready_ev.set()
        self.state.publish("brain", self.get_status())

        interval = 1.0 / max(0.2, fps)
        last_seq = -1
        last_pushed_channel = channel
        last_watch_seq = -1
        last_watch_mono = 0.0
        last_sample_mono = 0.0

        while not stop_ev.is_set():
            now = time.monotonic()
            if now >= self._current_deadline():
                with self._lock:
                    self._stop_reason = f"达到防空烧自动休眠时限 ({int(max_seconds)}s)"
                self.state.record_system_event(
                    level="info",
                    title=f"{'OpenAI' if is_cloud_openai else '本地'}视觉大脑自动休眠",
                    reason=f"已达到最大连续空闲/运行时间 {int(max_seconds)}s，自动休眠释放算力与额度。",
                    source="brain",
                )
                stop_ev.set()
                return None

            with self._lock:
                active_channel = self._channel
            if active_channel != last_pushed_channel:
                last_seq = -1
                last_watch_seq = -1
                frame_ring.clear()
                last_pushed_channel = active_channel

            # 1. 按 fps 抽帧维护最近 2 帧滑动环缓冲
            if now - last_sample_mono >= interval:
                last_sample_mono = now
                t_ing0 = time.monotonic()
                jpeg, seq, _ = self.state.get_latest_frame(active_channel)
                if jpeg is not None and seq != last_seq:
                    processed = preprocess_jpeg_for_brain(jpeg, roi=roi, max_width=640, jpeg_quality=80)
                    frame_ring.append(processed)
                    last_seq = seq
                    ing_ms = round((time.monotonic() - t_ing0) * 1000.0, 2)
                    with self._lock:
                        self._frames_sent += 1
                        self._frame_ingest_latencies.append(ing_ms)

            # 2. 优先消费人工指令（支持打断）；其次在帧有更新且达巡检周期时触发主动视觉巡检
            task_mode: str | None = None
            prompt_text = ""
            if not cmd_q.empty():
                while not cmd_q.empty():
                    cmd_text, _ = cmd_q.get_nowait()
                    prompt_text = cmd_text
                task_mode = "command"
            elif frame_ring and last_seq != last_watch_seq and (now - last_watch_mono) >= watch_interval:
                task_mode = "watch"
                prompt_text = initial_prompt or (
                    f"请根据最新 {len(frame_ring)} 帧 {active_channel} 画面，简短中文汇报目标状态并按需调用 1 个安全工具。"
                )

            if task_mode is not None:
                cancel_ev = threading.Event()
                with self._lock:
                    self._local_cancel_ev = cancel_ev
                max_tools = _bp.LOCAL_WATCH_MAX_ITEMS if task_mode == "watch" else _bp.LOCAL_COMMAND_MAX_ITEMS
                max_tokens = _bp.LOCAL_WATCH_MAX_TOKENS if task_mode == "watch" else _bp.LOCAL_COMMAND_MAX_TOKENS
                schema = _bp.build_local_response_schema(
                    mode=task_mode,
                    safe_skill_ids=self._safe_skill_ids_for_local() if task_mode == "command" else None,
                )
                sys_prompt = self._build_local_system_prompt(
                    mode=task_mode,
                    provider_label=f"OpenAI {model_id}" if is_cloud_openai else f"本地视觉模型 {model_id}",
                )
                frames_snapshot = list(frame_ring)

                def _track_conn(c: Any) -> None:
                    with self._lock:
                        self._local_active_conn = c

                try:
                    result = await asyncio.to_thread(
                        _bp.stream_local_openai_chat,
                        base_url=base_url,
                        model_id=model_id,
                        system_prompt=sys_prompt,
                        user_text=prompt_text,
                        frames_jpeg=frames_snapshot,
                        response_schema=schema,
                        max_tokens=max_tokens,
                        timeout=20.0 if is_cloud_openai else 12.0,
                        cancel_event=cancel_ev,
                        api_key=api_key,
                        use_proxy=is_cloud_openai,
                        on_connection=_track_conn,
                    )
                    if result.get("cancelled") or stop_ev.is_set():
                        continue

                    ttft_ms = result.get("ttft_ms")
                    total_ms = result.get("total_ms")
                    decode_tps = result.get("decode_tps")
                    with self._lock:
                        self._consecutive_local_failures = 0
                        if ttft_ms is not None:
                            self._first_latencies.append(float(ttft_ms))
                        if decode_tps is not None:
                            self._decode_tps_samples.append(float(decode_tps))
                    self._record_provider_metric(provider_name, first_ms=ttft_ms, tps=decode_tps)

                    if task_mode == "watch":
                        last_watch_seq = last_seq
                        last_watch_mono = time.monotonic()

                    speech, calls = _bp.parse_local_structured_reply(result.get("text", ""), max_tools=max_tools)
                    if speech:
                        self._publish_transcript(active_channel, speech, roi=roi)

                    for call_dict in calls:
                        if total_ms is not None:
                            with self._lock:
                                self._tool_latencies.append(float(total_ms))
                        await asyncio.to_thread(
                            self._execute_single_tool_call,
                            tool_name=call_dict["name"],
                            raw_args=call_dict.get("args") or {},
                            guard=guard,
                            channel=active_channel,
                            roi=roi,
                            last_merged_transcript=speech,
                            lat_ms=total_ms,
                            is_local_provider=not is_cloud_openai,
                            command_text=prompt_text if task_mode == "command" else "",
                        )
                        if stop_ev.is_set():
                            break
                    self.state.publish("brain", self.get_status())
                except Exception as exc:
                    if cancel_ev.is_set() or stop_ev.is_set():
                        continue
                    err_txt = f"{type(exc).__name__}: {exc}"
                    with self._lock:
                        self._consecutive_local_failures += 1
                        fail_cnt = self._consecutive_local_failures
                        self._last_error = err_txt
                    self.state.record_system_event(
                        level="warn",
                        title=f"{provider_name} 推理异常 ({fail_cnt}/{_bp.MAX_CONSECUTIVE_LOCAL_FAILURES})",
                        reason=err_txt[:260],
                        source="brain",
                    )
                    if fail_cnt >= _bp.MAX_CONSECUTIVE_LOCAL_FAILURES:
                        reason = f"{provider_name} 连续失败 {fail_cnt} 次（最后错误: {err_txt[:160]}）"
                        if not is_cloud_openai and opts.get("fallback_to_gemini") and self._gemini_ready():
                            return reason
                        with self._lock:
                            self._stop_reason = reason
                        stop_ev.set()
                        return None
                    if task_mode == "watch":
                        last_watch_mono = time.monotonic()
                finally:
                    with self._lock:
                        if self._local_cancel_ev is cancel_ev:
                            self._local_cancel_ev = None

            # 3. 轻量等待（有新指令或停机信号时立即唤醒）
            wait_s = min(0.08, max(0.02, self._current_deadline() - time.monotonic()))
            try:
                await asyncio.wait_for(stop_ev.wait(), timeout=wait_s)
            except asyncio.TimeoutError:
                pass
        return None

    async def _run_local_streaming_session(
        self,
        opts: dict[str, Any],
        guard: Any,
        deadline: float,
        stop_ev: asyncio.Event,
    ) -> str | None:
        """本地 `ov-streaming serve` 高帧率主动盯屏监控循环（含严格槽位清理与异常回退）。"""
        base_url: str = opts["local_base_url"]
        channel: str = opts["channel"]
        fps: float = opts["fps"]
        roi: tuple[float, float, float, float] | None = opts["roi"]
        max_seconds: float = opts["max_seconds"]
        initial_prompt: str | None = opts["prompt"]

        client = _bp.LocalOVStreamingClient(base_url, timeout=10.0)
        try:
            _, open_ms = await asyncio.to_thread(
                client.open_session,
                max_responses=2,
                max_response_tokens=96,
                max_visual_frames=32,
                compact_to_visual_frames=16,
            )
        except Exception as exc:
            err_txt = f"ov-streaming 建会话失败: {type(exc).__name__}: {exc}"
            with self._lock:
                self._last_error = err_txt
            if opts.get("fallback_to_gemini") and self._gemini_ready():
                return err_txt
            raise RuntimeError(err_txt) from exc

        start_mono = time.monotonic()
        sse_stop = threading.Event()
        with self._lock:
            self._streaming_client = client
            self._active_session = client
            self._streaming_start_mono = start_mono
            self._connect_ms = open_ms
            self._consecutive_local_failures = 0
        self.state.publish("brain", self.get_status())

        def _handle_ov_event(ev_name: str, payload: dict[str, Any]) -> None:
            now_m = time.monotonic()
            if ev_name == "input.done":
                lat = payload.get("latency_ms") or payload.get("elapsed_ms")
                if isinstance(lat, (int, float)) and math.isfinite(lat):
                    with self._lock:
                        self._frame_ingest_latencies.append(round(float(lat), 1))
            elif ev_name == "response.created":
                rid = str(payload.get("response_id") or payload.get("id") or "").strip()
                if rid:
                    with self._lock:
                        self._active_streaming_resp_id = rid
            elif ev_name in ("response.output_text.done", "response.done"):
                text = str(payload.get("text") or payload.get("output_text") or "").strip()
                if text and text != "<silence>":
                    self._record_first_latency(now_m)
                    lat_ms = payload.get("latency_ms")
                    tps = payload.get("decode_tps") or payload.get("tokens_per_second")
                    if isinstance(lat_ms, (int, float)) and math.isfinite(lat_ms):
                        with self._lock:
                            self._first_latencies.append(round(float(lat_ms), 1))
                    if isinstance(tps, (int, float)) and math.isfinite(tps):
                        with self._lock:
                            self._decode_tps_samples.append(round(float(tps), 1))
                    self._record_provider_metric(
                        "local_ov25_streaming",
                        first_ms=float(lat_ms) if isinstance(lat_ms, (int, float)) else None,
                        tps=float(tps) if isinstance(tps, (int, float)) else None,
                    )
                    self._publish_transcript(channel, text, roi=roi)
                if ev_name == "response.done":
                    with self._lock:
                        self._active_streaming_resp_id = None
            elif ev_name == "session.closed":
                sse_stop.set()

        def _sse_worker() -> None:
            try:
                client.consume_events(on_event=_handle_ov_event, stop_flag=sse_stop)
            except Exception as exc:
                if not sse_stop.is_set():
                    with self._lock:
                        self._last_error = f"ov-streaming SSE 中断: {exc}"

        sse_thread = threading.Thread(target=_sse_worker, name=f"hub-ov-sse-{channel}", daemon=True)
        sse_thread.start()

        interval = 1.0 / max(0.2, fps)
        last_seq = -1
        last_pushed_channel = channel
        first_sent = False
        fallback_reason: str | None = None
        try:
            while not stop_ev.is_set() and not sse_stop.is_set():
                now = time.monotonic()
                if now >= self._current_deadline():
                    with self._lock:
                        self._stop_reason = f"达到防空烧自动休眠时限 ({int(max_seconds)}s)"
                    self.state.record_system_event(
                        level="info",
                        title="ov-streaming 盯屏大脑自动休眠",
                        reason=f"已达到最大连续空闲/运行时间 {int(max_seconds)}s，自动释放会话槽位。",
                        source="brain",
                    )
                    stop_ev.set()
                    break

                with self._lock:
                    active_channel = self._channel
                if active_channel != last_pushed_channel:
                    last_seq = -1
                    last_pushed_channel = active_channel

                jpeg, seq, _ = self.state.get_latest_frame(active_channel)
                if jpeg is not None and seq != last_seq:
                    processed = preprocess_jpeg_for_brain(jpeg, roi=roi, max_width=640, jpeg_quality=80)
                    rel_ts = max(0.0, now - start_mono)
                    prompt_arg = (initial_prompt or "持续观察机械臂与目标区域状态，有关键变化或异常再用一句中文播报。") if not first_sent else None
                    try:
                        self._last_trigger["t"] = time.monotonic()
                        self._last_trigger["got_first"] = False
                        _, ingest_ms = await asyncio.to_thread(
                            client.push_frame_message,
                            processed,
                            timestamp_sec=rel_ts,
                            prompt=prompt_arg,
                        )
                        first_sent = True
                        last_seq = seq
                        with self._lock:
                            self._frames_sent += 1
                            self._consecutive_local_failures = 0
                            self._frame_ingest_latencies.append(ingest_ms)
                    except Exception as exc:
                        err_txt = f"{type(exc).__name__}: {exc}"
                        with self._lock:
                            self._consecutive_local_failures += 1
                            fail_cnt = self._consecutive_local_failures
                            self._last_error = err_txt
                        if fail_cnt >= _bp.MAX_CONSECUTIVE_LOCAL_FAILURES:
                            reason = f"local_ov25_streaming 连续推帧失败 {fail_cnt} 次（{err_txt[:140]}）"
                            if opts.get("fallback_to_gemini") and self._gemini_ready():
                                fallback_reason = reason
                                break
                            with self._lock:
                                self._stop_reason = reason
                            stop_ev.set()
                            break

                sleep_target = min(interval, max(0.05, self._current_deadline() - time.monotonic()))
                try:
                    await asyncio.wait_for(stop_ev.wait(), timeout=sleep_target)
                except asyncio.TimeoutError:
                    pass
        finally:
            sse_stop.set()
            await asyncio.to_thread(client.close_session)
            sse_thread.join(timeout=2.0)
            with self._lock:
                if self._streaming_client is client:
                    self._streaming_client = None
                self._active_streaming_resp_id = None
        return fallback_reason

    async def _async_send_audio(self, session: Any, pcm_bytes: bytes, *, end_of_stream: bool = False) -> None:
        if pcm_bytes:
            self._last_trigger["t"] = time.monotonic()
            self._last_trigger["got_first"] = False
            self._last_trigger["got_tool"] = False
            if self._session_factory is not None:
                await session.send_realtime_input(
                    audio={"data": pcm_bytes, "mime_type": f"audio/pcm;rate={BRAIN_AUDIO_INPUT_RATE}"}
                )
            else:
                from google.genai import types

                await session.send_realtime_input(
                    audio=types.Blob(data=pcm_bytes, mime_type=f"audio/pcm;rate={BRAIN_AUDIO_INPUT_RATE}")
                )
        if end_of_stream:
            await session.send_realtime_input(audio_stream_end=True)

    def _emit_brain_audio(self, pcm_chunk: bytes) -> None:
        if not pcm_chunk:
            return
        with self._lock:
            self._audio_seq += 1
            seq = self._audio_seq
            self._audio_chunks_recv += 1
        self.state.publish(
            "brain_audio",
            {
                "seq": seq,
                "sample_rate": BRAIN_AUDIO_OUTPUT_RATE,
                "pcm_b64": base64.b64encode(pcm_chunk).decode("ascii"),
            },
        )

    def _emit_brain_audio_clear(self, reason: str) -> None:
        self.state.publish(
            "brain_audio_clear",
            {
                "reason": str(reason or "interrupted")[:160],
                "ts": round(time.time(), 3),
            },
        )

    def _publish_user_voice_transcript(self, text: str, *, asr_ms: float | None = None) -> None:
        clean = text.strip()
        if not clean:
            return
        with self._lock:
            entry: dict[str, Any] = {
                "seq": self._next_transcript_seq_locked(),
                "role": "user",
                "source": "voice",
                "provider": self._active_provider,
                "text": clean[:600],
                "time": _now_iso(),
                "ts": round(time.time(), 3),
            }
            if asr_ms is not None:
                entry["asr_ms"] = round(float(asr_ms), 1)
            self._recent_transcripts.append(entry)
        title = f"用户语音指令转写 ({asr_ms:.0f}ms)" if asr_ms is not None else "用户语音指令转写"
        self.state.record_system_event(
            level="info",
            title=title,
            reason=clean[:300],
            source="brain",
        )
        self.state.publish("brain", self.get_status())

    async def _send_video_frame(self, session: Any, jpeg_bytes: bytes) -> None:
        if self._session_factory is not None:
            await session.send_realtime_input(video={"data": jpeg_bytes, "mime_type": "image/jpeg"})
        else:
            from google.genai import types

            await session.send_realtime_input(video=types.Blob(data=jpeg_bytes, mime_type="image/jpeg"))

    async def _receiver_loop(
        self,
        session: Any,
        guard: Any,
        channel: str,
        roi: tuple[float, float, float, float] | None,
        stop_ev: asyncio.Event,
    ) -> None:
        turn_buf: list[str] = []
        input_buf: list[str] = []
        audio_buf = bytearray()
        last_merged_transcript = ""

        def _flush_audio(*, force: bool = False) -> None:
            while len(audio_buf) >= BRAIN_AUDIO_FLUSH_BYTES:
                take = BRAIN_AUDIO_FLUSH_BYTES - (BRAIN_AUDIO_FLUSH_BYTES % 2)
                chunk = bytes(audio_buf[:take])
                del audio_buf[:take]
                self._emit_brain_audio(chunk)
            if force and len(audio_buf) >= 2:
                even_len = len(audio_buf) - (len(audio_buf) % 2)
                chunk = bytes(audio_buf[:even_len])
                del audio_buf[:even_len]
                self._emit_brain_audio(chunk)

        def _flush_input_transcript() -> None:
            if input_buf:
                merged_in = "".join(input_buf).strip()
                input_buf.clear()
                if merged_in:
                    self._publish_user_voice_transcript(merged_in)

        try:
            while not stop_ev.is_set():
                got_any = False
                async for message in session.receive():
                    got_any = True
                    now = time.monotonic()
                    content = getattr(message, "server_content", None)
                    if content is not None:
                        in_tr = getattr(content, "input_transcription", None)
                        if in_tr and getattr(in_tr, "text", None):
                            self._touch_activity("input_transcription")
                            input_buf.append(str(in_tr.text))
                            if getattr(in_tr, "finished", False):
                                _flush_input_transcript()

                        model_turn = getattr(content, "model_turn", None)
                        if model_turn and getattr(model_turn, "parts", None):
                            _flush_input_transcript()
                            for part in model_turn.parts:
                                inline = getattr(part, "inline_data", None)
                                raw_data = getattr(inline, "data", None) if inline else None
                                if raw_data:
                                    mime = str(getattr(inline, "mime_type", "") or "").lower()
                                    if isinstance(raw_data, str):
                                        try:
                                            raw_bytes = base64.b64decode(raw_data)
                                        except Exception:
                                            raw_bytes = b""
                                    else:
                                        raw_bytes = bytes(raw_data)
                                    if raw_bytes and (not mime or "audio" in mime or "pcm" in mime):
                                        self._record_first_latency(now)
                                        with self._lock:
                                            self._audio_bytes_recv += len(raw_bytes)
                                        audio_buf.extend(raw_bytes)
                                        _flush_audio(force=False)

                        out_tr = getattr(content, "output_transcription", None)
                        if out_tr and getattr(out_tr, "text", None):
                            _flush_input_transcript()
                            self._touch_activity("output_transcription")
                            turn_buf.append(str(out_tr.text))
                            self._record_first_latency(now)

                        if getattr(content, "interrupted", False):
                            audio_buf.clear()
                            turn_buf.clear()
                            self._emit_brain_audio_clear("model_interrupted")
                            self.state.record_system_event(
                                level="info",
                                title="Live 大脑输出已被实时打断",
                                reason="收到人工新指令，模型已中断旧播报并转向新要求。",
                                source="brain",
                            )

                        if getattr(content, "turn_complete", False):
                            _flush_input_transcript()
                            _flush_audio(force=True)
                            if turn_buf:
                                merged = "".join(turn_buf).strip()
                                turn_buf.clear()
                                if merged:
                                    last_merged_transcript = merged
                                    self._publish_transcript(channel, merged, roi=roi)

                    tcall = getattr(message, "tool_call", None)
                    if tcall and getattr(tcall, "function_calls", None):
                        _flush_input_transcript()
                        responses: list[Any] = []
                        for call in tcall.function_calls:
                            lat_ms = (
                                round((now - self._last_trigger["t"]) * 1000.0, 1)
                                if self._last_trigger["t"] > 0
                                else None
                            )
                            if not self._last_trigger["got_tool"] and lat_ms is not None:
                                self._last_trigger["got_tool"] = True
                                with self._lock:
                                    self._tool_latencies.append(lat_ms)

                            with self._lock:
                                cur_ch = self._channel
                            verdict, applied_delta, extra_result = await asyncio.to_thread(
                                self._execute_single_tool_call,
                                tool_name=call.name,
                                raw_args=getattr(call, "args", None),
                                guard=guard,
                                channel=cur_ch,
                                roi=roi,
                                last_merged_transcript=last_merged_transcript,
                                lat_ms=lat_ms,
                                is_local_provider=False,
                                audio_buf=None,
                            )
                            if call.name == "estop" and verdict.get("allowed"):
                                audio_buf.clear()

                            responses.append(
                                self._make_tool_response(
                                    call,
                                    verdict,
                                    applied_delta=applied_delta,
                                    extra_result=extra_result,
                                )
                            )

                        if responses:
                            await session.send_tool_response(function_responses=responses)

                    if stop_ev.is_set():
                        break
                # 仅当本轮 receive() 未收到任何消息（通道自然结束）时跳出外层循环，支持真实多轮连续语音对话
                if not got_any:
                    break
        except asyncio.CancelledError:
            pass
        finally:
            _flush_input_transcript()
            if not stop_ev.is_set():
                _flush_audio(force=True)
            if turn_buf:
                merged = "".join(turn_buf).strip()
                if merged:
                    self._publish_transcript(channel, merged, roi=roi)

    def _execute_single_tool_call(
        self,
        *,
        tool_name: str,
        raw_args: dict[str, Any] | None,
        guard: Any,
        channel: str,
        roi: tuple[float, float, float, float] | None,
        last_merged_transcript: str,
        lat_ms: float | None,
        is_local_provider: bool,
        audio_buf: bytearray | None = None,
        command_text: str = "",
    ) -> tuple[dict[str, Any], dict[str, Any] | None, dict[str, Any] | None]:
        """统一工具护栏评估与执行器（全引擎共享 6 方向符号防反转，且对本地模型强制禁止真机越权）。"""
        prev_tid = self._tool_worker_tid
        self._tool_worker_tid = threading.get_ident()
        try:
            return self._execute_single_tool_call_impl(
                tool_name=tool_name,
                raw_args=raw_args,
                guard=guard,
                channel=channel,
                roi=roi,
                last_merged_transcript=last_merged_transcript,
                lat_ms=lat_ms,
                is_local_provider=is_local_provider,
                audio_buf=audio_buf,
                command_text=command_text,
            )
        finally:
            self._tool_worker_tid = prev_tid

    def _execute_single_tool_call_impl(
        self,
        *,
        tool_name: str,
        raw_args: dict[str, Any] | None,
        guard: Any,
        channel: str,
        roi: tuple[float, float, float, float] | None,
        last_merged_transcript: str,
        lat_ms: float | None,
        is_local_provider: bool,
        audio_buf: bytearray | None = None,
        command_text: str = "",
    ) -> tuple[dict[str, Any], dict[str, Any] | None, dict[str, Any] | None]:
        self._touch_activity(f"tool:{tool_name}")
        args_in = dict(raw_args or {})
        sign_guard_note: str | None = None
        if is_local_provider and "confirm_hardware" in args_in:
            # 铁血安全锁：本地模型永远无权设置 confirm_hardware=True
            args_in["confirm_hardware"] = False
        if command_text:
            # 确定性符号防反转兜底：明确单方向指令绝不允许向反方向运动
            args_in, sign_guard_note = _bp.enforce_local_direction_sign_guard(
                command_text,
                tool_name,
                args_in,
            )

        verdict = guard.evaluate(tool_name, args_in)
        if sign_guard_note:
            base_note = str(verdict.get("guard_note") or "").strip()
            verdict["guard_note"] = f"{base_note} | {sign_guard_note}" if base_note else sign_guard_note
        verdict["latency_ms"] = lat_ms
        verdict["time"] = _now_iso()
        verdict["ts"] = round(time.time(), 3)
        verdict["summary"] = (
            f"{json.dumps(verdict['safe_args'], ensure_ascii=False)} · {verdict['guard_note']}"
        )
        with self._lock:
            self._recent_actions.append(verdict)

        applied_delta: dict[str, Any] | None = None
        extra_result: dict[str, Any] | None = None
        if verdict["allowed"]:
            safe_args = verdict["safe_args"]
            brain_src = f"brain:{self._model}"
            tool_reason = str(safe_args.get("reason") or verdict.get("guard_note") or "")[:200]
            if tool_name == "nudge_xy":
                applied_delta = self.state.apply_control_delta(
                    dx_mm=safe_args.get("dx_mm", 0.0),
                    dy_mm=safe_args.get("dy_mm", 0.0),
                    source=brain_src,
                    reason=tool_reason,
                )
            elif tool_name == "nudge_z":
                applied_delta = self.state.apply_control_delta(
                    dz_mm=safe_args.get("dz_mm", 0.0),
                    source=brain_src,
                    reason=tool_reason,
                )
            elif tool_name == "adjust_tilt":
                applied_delta = self.state.apply_control_delta(
                    delta_deg=safe_args.get("delta_deg", 0.0),
                    source=brain_src,
                    reason=tool_reason,
                )
            elif tool_name == "switch_phase":
                applied_delta = self.state.apply_control_delta(
                    phase_override=safe_args.get("phase"),
                    source=brain_src,
                    reason=tool_reason,
                )
                if self._on_scheduler_status is not None and not self._has_running_job():
                    extra_result = {
                        "no_running_job": True,
                        "hint": "当前没有运行中的任务（上一任务已结束退出），如需启动新任务请调用 run_skill。",
                    }
                    verdict["guard_note"] = "已写入阶段标记（当前无运行中任务，已提示模型按需启动新任务）"
            elif tool_name == "estop":
                applied_delta = self.state.apply_control_delta(
                    estop=True,
                    source=brain_src,
                    reason=tool_reason or "Live 视觉大脑触发急停",
                )
            elif tool_name == "list_skills":
                extra_result = self._exec_list_skills()
            elif tool_name == "run_skill":
                ok_exec, exec_res, note_exec = self._exec_run_skill(
                    safe_args,
                    is_local_provider=is_local_provider,
                )
                extra_result = exec_res
                verdict["guard_note"] = note_exec
                verdict["summary"] = (
                    f"{json.dumps(verdict['safe_args'], ensure_ascii=False)} · {note_exec}"
                )
                if not ok_exec:
                    verdict["allowed"] = False
            elif tool_name == "stop_skill":
                ok_exec, exec_res, note_exec = self._exec_stop_skill(tool_reason)
                extra_result = exec_res
                verdict["guard_note"] = note_exec
                verdict["summary"] = (
                    f"{json.dumps(verdict['safe_args'], ensure_ascii=False)} · {note_exec}"
                )
                if not ok_exec:
                    verdict["allowed"] = False
            elif tool_name == "ui_action":
                act = safe_args.get("action", "")
                tgt = safe_args.get("target", "")
                if act == "reset_delta":
                    applied_delta = self.state.apply_control_delta(
                        reset=True,
                        source=brain_src,
                        reason=tool_reason or "AI 语音归零微调偏置",
                    )
                elif act == "set_brain_channel" and tgt:
                    self.switch_channel(tgt)
                ui_payload = {
                    "action": act,
                    "target": tgt,
                    "reason": tool_reason,
                    "source": brain_src,
                    "ts": round(time.time(), 3),
                }
                self.state.publish("ui_action", ui_payload)
                extra_result = {"ui_action_sent": ui_payload}

        tag = "放行" if verdict["allowed"] else "拦截"
        level = "estop" if (tool_name == "estop" and verdict["allowed"]) else (
            "info" if verdict["allowed"] else "warn"
        )
        self.state.record_system_event(
            level=level,
            title=f"Live 大脑工具[{tag}]：{tool_name}",
            reason=f"参数={json.dumps(verdict['safe_args'], ensure_ascii=False)} | 护栏={verdict['guard_note']}",
            source="brain",
        )
        hud_overlay = build_brain_hud_overlay(
            channel,
            verdict,
            roi=roi,
            last_transcript=last_merged_transcript,
        )
        self.state.set_overlay(channel, hud_overlay)
        self.state.publish("brain", self.get_status())

        if tool_name == "estop" and verdict["allowed"]:
            if audio_buf is not None:
                audio_buf.clear()
            self._emit_brain_audio_clear("estop")
            if self._on_estop_tool is not None:
                estop_reason = str(verdict["safe_args"].get("reason") or "Live 视觉大脑触发急停")
                try:
                    self._on_estop_tool(estop_reason)
                except Exception:
                    pass

        return verdict, applied_delta, extra_result

    def _record_first_latency(self, now: float) -> None:
        if not self._last_trigger["got_first"] and self._last_trigger["t"] > 0:
            self._last_trigger["got_first"] = True
            lat_ms = round((now - self._last_trigger["t"]) * 1000.0, 1)
            with self._lock:
                self._first_latencies.append(lat_ms)
                prov = self._active_provider
            self._record_provider_metric(prov, first_ms=lat_ms)

    def _publish_transcript(
        self,
        channel: str,
        text: str,
        *,
        roi: tuple[float, float, float, float] | None = None,
    ) -> None:
        with self._lock:
            entry = {
                "seq": self._next_transcript_seq_locked(),
                "role": "assistant",
                "provider": self._active_provider,
                "text": text[:600],
                "time": _now_iso(),
                "ts": round(time.time(), 3),
            }
            self._recent_transcripts.append(entry)
        # 在叠加 HUD 上同步更新最新 AI 播报字幕，同时保留 ROI 框
        boxes = []
        if roi is not None:
            x1, y1, x2, y2 = roi
            boxes.append({
                "x": x1,
                "y": y1,
                "w": round(x2 - x1, 4),
                "h": round(y2 - y1, 4),
                "label": "LIVE ROI 监督区",
                "color": "#38bdf8",
            })
        self.state.set_overlay(channel, {
            "boxes": boxes,
            "points": [],
            "arrows": [],
            "hud_note": f"AI大脑: {text[:160]}",
        })
        self.state.publish("brain", self.get_status())

    def _exec_list_skills(self) -> dict[str, Any]:
        if self._on_list_skills is None:
            return {"skills": [], "note": "调度器未接入"}
        try:
            data = self._on_list_skills() or {}
            compact = [
                {
                    "id": s.get("id"),
                    "name": s.get("name"),
                    "enabled": bool(s.get("enabled", True)),
                    "requires_real_hardware": bool(s.get("requires_real_hardware", False)),
                }
                for s in (data.get("skills") or [])
                if isinstance(s, dict)
            ]
            sched = data.get("scheduler") or {}
            running = sched.get("running_job")
            return {
                "skills": compact,
                "running_job": {
                    "skill_id": running.get("skill_id"),
                    "skill_name": running.get("skill_name"),
                    "status": running.get("status"),
                } if isinstance(running, dict) else None,
            }
        except Exception as exc:
            return {"error": str(exc)}

    def _exec_run_skill(
        self,
        safe_args: dict[str, Any],
        *,
        is_local_provider: bool = False,
    ) -> tuple[bool, dict[str, Any], str]:
        if self._on_run_skill is None:
            return False, {"error": "调度器未接入"}, "调度器未接入"
        skill_id = str(safe_args.get("skill_id", "")).strip()
        confirm_hw = False if is_local_provider else bool(safe_args.get("confirm_hardware", False))
        if is_local_provider:
            safe_args["confirm_hardware"] = False

        # 读取目标技能元数据执行真机二次确认闸门与本地模型防越权拦截
        skills_by_id: dict[str, dict[str, Any]] = {}
        if self._on_list_skills is not None:
            try:
                for sk in (self._on_list_skills() or {}).get("skills") or []:
                    if isinstance(sk, dict) and sk.get("id"):
                        skills_by_id[str(sk["id"])] = sk
            except Exception:
                pass

        # 铁血安全锁：本地小模型 Provider 严禁触发任何真机硬件技能
        meta = skills_by_id.get(skill_id)
        if is_local_provider and (
            skill_id.startswith(("real_", "hw_")) or (meta is not None and meta.get("requires_real_hardware"))
        ):
            msg = f"安全拦截：本地模型引擎禁止触发真机硬件技能 [{skill_id}]，已阻断越权调用！"
            return False, {"blocked_reason": "local_provider_hardware_forbidden", "skill_id": skill_id}, msg

        redirect_note = ""

        if meta is not None and meta.get("requires_real_hardware") and not confirm_hw:
            msg = (
                f"安全拦截：真机技能 [{meta.get('name', skill_id)}] 禁止单步语音直接触发！"
                "请先口头向操作员复述技能与参数，待操作员明确确认后，再携带 confirm_hardware=true 调用。"
            )
            return False, {"blocked_reason": "require_hardware_confirmation", "skill_id": skill_id}, msg

        # 仅透传该技能 schema 支持的参数，避免跨技能参数报错
        allowed_param_names: set[str] | None = None
        if meta is not None and isinstance(meta.get("params"), list):
            allowed_param_names = {
                str(p.get("name")) for p in meta["params"] if isinstance(p, dict) and p.get("name")
            }
        run_params: dict[str, Any] = {}
        for k in ("pattern", "slowmo", "duration", "fps", "cup_dy_mm"):
            if k in safe_args and safe_args[k] is not None:
                if allowed_param_names is None or k in allowed_param_names:
                    run_params[k] = safe_args[k]

        try:
            res = self._on_run_skill(skill_id, run_params, confirm_hw)
            job = res.get("job") if isinstance(res, dict) else {}
            job_name = (job or {}).get("skill_name") or skill_id
            return (
                True,
                {"started": True, "skill_id": skill_id, "job_id": (job or {}).get("job_id"), "params": run_params},
                f"已通过语音启动：{job_name}{redirect_note}",
            )
        except Problem as exc:
            return False, {"started": False, "status_code": exc.code, "error": exc.reason}, exc.reason
        except Exception as exc:
            return False, {"started": False, "error": str(exc)}, f"启动技能异常: {exc}"

    def _exec_stop_skill(self, reason: str) -> tuple[bool, dict[str, Any], str]:
        if self._on_stop_skill is None:
            return False, {"stopped": False, "error": "调度器未接入"}, "调度器未接入"
        try:
            res = self._on_stop_skill(reason)
            stopped = bool(res.get("stopped")) if isinstance(res, dict) else True
            note = "已优雅停止当前运行任务" if stopped else "当前没有正在运行的任务"
            return True, {"stopped": stopped, "detail": res}, note
        except Exception as exc:
            return False, {"stopped": False, "error": str(exc)}, f"停止任务异常: {exc}"

    def _make_tool_response(
        self,
        call: Any,
        verdict: dict[str, Any],
        *,
        applied_delta: dict[str, Any] | None = None,
        extra_result: dict[str, Any] | None = None,
    ) -> Any:
        payload: dict[str, Any] = {
            "status": "applied_ok" if (verdict["allowed"] and (applied_delta is not None or extra_result is not None)) else (
                "simulated_ok" if verdict["allowed"] else "rejected_by_guard"
            ),
            "applied_args": verdict["safe_args"],
            "guard_note": verdict["guard_note"],
        }
        if applied_delta is not None:
            payload["control_delta"] = {
                "seq": applied_delta.get("seq"),
                "dx_mm": applied_delta.get("dx_mm"),
                "dy_mm": applied_delta.get("dy_mm"),
                "dz_mm": applied_delta.get("dz_mm"),
                "delta_deg": applied_delta.get("delta_deg"),
                "phase_override": applied_delta.get("phase_override"),
                "estop": applied_delta.get("estop"),
            }
        if extra_result is not None:
            payload["result"] = extra_result
        if self._session_factory is not None:
            return {"id": getattr(call, "id", ""), "name": call.name, "response": payload}
        from google.genai import types

        return types.FunctionResponse(
            id=call.id,
            name=call.name,
            scheduling=types.FunctionResponseScheduling.WHEN_IDLE,
            response=payload,
        )
