"""泛化具身远程中控台核心状态机、多路视频缓冲、黑匣子落盘与旧证据兼容只读扫描。

纯 Python 标准库实现，兼容 Python 3.10 ~ 3.14（Windows / Linux）。
严禁硬编码具体机器人任务逻辑；一切步骤、指标、叠加标注、事件均由外部推流数据驱动。
"""
from __future__ import annotations

import base64
from collections import deque
import datetime as dt
import importlib.util
import json
import math
import os
from pathlib import Path
import queue
import re
import stat
import struct
import threading
import time
import urllib.parse
import uuid
from typing import Any, Callable

try:
    from embodied_hub import protocol as _proto
except ImportError:  # 允许从 embodied_hub 目录内部直接运行
    try:
        import protocol as _proto  # type: ignore[no-redef]
    except ImportError:
        _proto = None  # type: ignore[assignment]


MAX_FRAME_BYTES = getattr(_proto, "DEFAULT_FRAME_MAX_BYTES", 2 * 1024 * 1024)
MAX_SNAPSHOT_BYTES = getattr(_proto, "DEFAULT_IMAGE_MAX_BYTES", 4 * 1024 * 1024)
MAX_LOG_BYTES = 2 * 1024 * 1024          # 日志文件上限 2 MiB
MAX_LEGACY_FRAME_BYTES = 16 * 1024 * 1024
MAX_METRIC_HISTORY = getattr(_proto, "DEFAULT_METRIC_HISTORY_LIMIT", 120)
MAX_MEMORY_EVENTS = getattr(_proto, "DEFAULT_EVENT_HISTORY_LIMIT", 500)
MAX_SSE_QUEUE = 256                      # 每个 SSE 客户端有界队列上限
MAX_CONTROL_DELTA_HISTORY = 40           # 实时微调偏置历史上限

# V3 双向闭环实时微调硬护栏（单步限幅 + 累计防漂飞总限幅）
CONTROL_STEP_XY_MM = 10.0
CONTROL_STEP_Z_MM = 10.0
CONTROL_STEP_DEG = 5.0
CONTROL_TOTAL_XY_MM = 40.0
CONTROL_TOTAL_Z_MM = 30.0
CONTROL_TOTAL_DEG = 15.0
ALLOWED_PHASE_OVERRIDES: tuple[str, ...] = ("align", "blend", "heart", "fast_cut", "hold", "resume")

_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,79}$")
_SAFE_CHANNEL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,47}$")
_SAFE_FILENAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,119}$")
_STEP_FRAME_RE = re.compile(r"obs_step_([0-9]{1,6})\.png", re.I)

# 兼容仓库旧版抓取擂台 11 项评判门禁
LEGACY_GATES: dict[str, tuple[str, str, str]] = {
    "lift_ge_100mm": ("终态离桌", "lift_mm", "≥ 100 mm"),
    "held_at_least_1_5s": ("悬停时间", "hold_dur_s", "≥ 1.5 s"),
    "drop_le_18mm": ("悬停下滑", "drop_after_hold_mm", "≤ 18 mm"),
    "tilt_le_12deg": ("杯托倾角", "holder_tilt_deg", "≤ 12°"),
    "inner_cup_slide_le_5mm": ("内杯滑移", "inner_cup_slide_mm", "≤ 5 mm"),
    "inner_cup_rel_tilt_le_5deg": ("内外倾角差", "inner_cup_rel_tilt_deg", "≤ 5°"),
    "zero_arm_table_hit": ("手臂碰桌", "arm_table_hits", "0 次"),
    "zero_hand_cup_rim_hit": ("触碰杯沿", "hand_cup_rim_hits", "0 次"),
    "zero_force_spike_500N": ("冲击 > 500 N", "force_spike_steps", "0 步"),
    "zero_drop_to_table_after_lift": ("提离后掉桌", "payload_table_hits_after_lift", "0 次"),
    "holding_now_with_contact": ("终态接触", "final_contacts", "≥ 2 点"),
}

# 零外部依赖的最小合法 1x1 深灰 JPEG（当 cv2 与 PIL 均不可用时作为占位兜底）
_MINIMAL_FALLBACK_JPEG = bytes.fromhex(
    "ffd8ffe000104a46494600010101004800480000"
    "ffdb004300080606070605080707070909080a0c"
    "140d0c0b0b0c1912130f141d1a1f1e1d1a1c1c20"
    "242e2720222c231c1c2837292c30313434341f27"
    "393d38323c2e333432ffc0000b08000100010101"
    "1100ffc400140001000000000000000000000000"
    "00000009ffc40014100100000000000000000000"
    "000000000000ffda0008010100003f00d2cf20ffd9"
)


class Problem(Exception):
    """带 HTTP 状态码的可控业务/安全异常。"""

    def __init__(self, code: int, reason: str, extra: dict[str, Any] | None = None) -> None:
        super().__init__(reason)
        self.code = int(code)
        self.reason = str(reason)
        self.extra = extra or {}


# ---------------------------------------------------------------------------
# 1. 严格安全路径校验与读取工具（防穿越、防符号链接/NTFS Junction、防硬链接）
# ---------------------------------------------------------------------------

def is_regular_safe(path: Path, directory: bool = False) -> bool:
    """检查目标是否为常规目录或单硬链常规文件，绝不跟随符号链接与 NTFS 重解析点。"""
    try:
        st = path.lstat()
    except OSError:
        return False
    if getattr(st, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400):
        return False
    if directory:
        return stat.S_ISDIR(st.st_mode)
    return stat.S_ISREG(st.st_mode) and st.st_nlink == 1


def is_path_within(root: Path, path: Path, directory: bool = False) -> bool:
    """验证 path 严格位于 root 目录内且中间任意祖先均无符号链接或重解析点。"""
    try:
        root_resolved = root.resolve()
        parts = path.relative_to(root_resolved).parts
        if not parts:
            return False
        for part in parts:
            if not part or part in (".", "..") or ":" in part or "\\" in part or "/" in part or "\x00" in part:
                return False
        cursor = root_resolved
        for part in parts[:-1]:
            cursor = cursor / part
            if not is_regular_safe(cursor, directory=True):
                return False
        if not is_regular_safe(path, directory=directory):
            return False
        resolved = path.resolve(strict=True)
        return os.path.normcase(str(resolved)) == os.path.normcase(str(path))
    except (OSError, ValueError, RuntimeError):
        return False


def safe_read_file(root: Path, path: Path, limit: int) -> bytes:
    """在校验路径边界与 TOCTOU 后安全读取文件内容。"""
    if not is_path_within(root, path, directory=False):
        raise Problem(404, "文件未登记或不可读")
    try:
        with path.open("rb") as fh:
            st = os.fstat(fh.fileno())
            if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or not os.path.samestat(st, path.lstat()):
                raise Problem(403, "拒绝外链或非常规文件")
            data = fh.read(limit + 1)
    except Problem:
        raise
    except OSError:
        raise Problem(404, "文件未登记或不可读") from None
    if len(data) > limit:
        raise Problem(413, f"文件大小超出上限 ({limit} 字节)")
    return data


def validate_safe_id(value: Any, label: str = "id", *, is_channel: bool = False) -> str:
    """校验标识符（session_id / channel / snapshot_id），彻底阻断路径穿越。"""
    if not isinstance(value, str):
        raise Problem(400, f"{label} 必须为字符串")
    text = value.strip()
    pattern = _SAFE_CHANNEL_RE if is_channel else _SAFE_ID_RE
    if not text or ".." in text or not pattern.fullmatch(text):
        raise Problem(403, f"非法 {label}（仅允许字母、数字及 _.-）")
    return text


def validate_safe_filename(value: Any, label: str = "filename") -> str:
    """校验单级文件名，禁止路径分隔符与 ..。"""
    if not isinstance(value, str):
        raise Problem(400, f"{label} 必须为字符串")
    text = value.strip()
    if not text or ".." in text or "/" in text or "\\" in text or not _SAFE_FILENAME_RE.fullmatch(text):
        raise Problem(403, f"非法 {label}")
    return text


def _safe_number(val: Any) -> int | float | None:
    if isinstance(val, bool):
        return None
    if isinstance(val, (int, float)) and math.isfinite(val) and -1e12 < val < 1e12:
        return val
    return None


def _clamp01(val: Any, default: float = 0.0) -> float:
    num = _safe_number(val)
    if num is None:
        return default
    return round(max(0.0, min(1.0, float(num))), 4)


def _now_iso() -> str:
    return dt.datetime.now().isoformat(timespec="seconds")


def _atomic_write_json(path: Path, data: Any) -> None:
    """原子写入 JSON，避免并发读到半截文件。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False).encode("utf-8")
    tmp = path.with_name(f".{path.name}.{threading.get_ident()}.tmp")
    try:
        with tmp.open("wb") as fh:
            fh.write(raw)
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass


# ---------------------------------------------------------------------------
# 2. JPEG 辅助函数（尺寸解析 + 占位帧生成 + Overlay 规范化）
# ---------------------------------------------------------------------------

def parse_jpeg_size(data: bytes) -> tuple[int, int] | None:
    """纯 Python 解析 JPEG 宽高，无需 OpenCV 或 PIL。"""
    if len(data) < 4 or data[:2] != b"\xff\xd8":
        return None
    idx = 2
    n = len(data)
    while idx + 4 <= n:
        if data[idx] != 0xFF:
            idx += 1
            continue
        while idx < n and data[idx] == 0xFF:
            idx += 1
        if idx >= n:
            break
        marker = data[idx]
        idx += 1
        if marker in (0xD8, 0xD9, 0x01) or (0xD0 <= marker <= 0xD7):
            continue
        if idx + 2 > n:
            break
        seg_len = struct.unpack(">H", data[idx:idx + 2])[0]
        if seg_len < 2 or idx + seg_len > n:
            break
        # SOF0..SOF3, SOF5..SOF7, SOF9..SOF11, SOF13..SOF15
        if marker in (0xC0, 0xC1, 0xC2, 0xC3, 0xC5, 0xC6, 0xC7, 0xC9, 0xCA, 0xCB, 0xCD, 0xCE, 0xCF):
            if seg_len >= 7:
                height, width = struct.unpack(">HH", data[idx + 3:idx + 7])
                return int(width), int(height)
            break
        idx += seg_len
    return None


_PLACEHOLDER_CACHE: dict[str, bytes] = {}
_PLACEHOLDER_LOCK = threading.Lock()


def make_placeholder_jpeg(channel: str = "head") -> bytes:
    """生成轻量待机占位 JPEG（有 cv2/PIL 时绘制深空网格待机帧，否则返回标准合法 JPEG）。"""
    key = channel[:32]
    with _PLACEHOLDER_LOCK:
        cached = _PLACEHOLDER_CACHE.get(key)
        if cached is not None:
            return cached

    data: bytes | None = None
    try:
        import cv2
        import numpy as np

        w, h = 640, 360
        img = np.full((h, w, 3), (24, 18, 14), dtype=np.uint8)
        for gx in range(0, w, 40):
            cv2.line(img, (gx, 0), (gx, h), (42, 32, 26), 1)
        for gy in range(0, h, 40):
            cv2.line(img, (0, gy), (w, gy), (42, 32, 26), 1)
        cv2.circle(img, (w // 2, h // 2), 68, (96, 72, 48), 1)
        cv2.circle(img, (w // 2, h // 2), 34, (140, 100, 56), 1)
        cv2.line(img, (w // 2 - 80, h // 2), (w // 2 + 80, h // 2), (110, 82, 50), 1)
        cv2.line(img, (w // 2, h // 2 - 80), (w // 2, h // 2 + 80), (110, 82, 50), 1)
        cv2.putText(
            img,
            f"STANDBY // CHANNEL: {key.upper()}",
            (24, 40),
            cv2.FONT_HERSHEY_SIMPLEX,
            0.65,
            (230, 195, 130),
            1,
            cv2.LINE_AA,
        )
        cv2.putText(
            img,
            "Waiting for live video stream...",
            (24, h - 24),
            cv2.FONT_HERSHEY_SIMPLEX,
            0.55,
            (170, 160, 150),
            1,
            cv2.LINE_AA,
        )
        ok, buf = cv2.imencode(".jpg", img, [int(cv2.IMWRITE_JPEG_QUALITY), 72])
        if ok:
            data = buf.tobytes()
    except Exception:
        data = None

    if data is None:
        try:
            from io import BytesIO
            from PIL import Image

            im = Image.new("RGB", (320, 180), (16, 20, 28))
            bio = BytesIO()
            im.save(bio, format="JPEG", quality=75)
            data = bio.getvalue()
        except Exception:
            data = _MINIMAL_FALLBACK_JPEG

    with _PLACEHOLDER_LOCK:
        if len(_PLACEHOLDER_CACHE) < 32:
            _PLACEHOLDER_CACHE[key] = data
    return data


def normalize_overlay(channel: str, raw: dict[str, Any], ts: float | None = None) -> dict[str, Any]:
    """校验并规范化 0.0~1.0 归一化视觉叠加标注结构。"""
    if not isinstance(raw, dict):
        raise Problem(400, "overlay 必须为 JSON 对象")
    boxes: list[dict[str, Any]] = []
    for item in (raw.get("boxes") or [])[:64]:
        if not isinstance(item, dict):
            continue
        boxes.append({
            "x": _clamp01(item.get("x", 0.0)),
            "y": _clamp01(item.get("y", 0.0)),
            "w": _clamp01(item.get("w", 0.0)),
            "h": _clamp01(item.get("h", 0.0)),
            "label": str(item.get("label", ""))[:80],
            "color": str(item.get("color", "#22d3ee"))[:32],
        })

    points: list[dict[str, Any]] = []
    for item in (raw.get("points") or [])[:64]:
        if not isinstance(item, dict):
            continue
        points.append({
            "x": _clamp01(item.get("x", 0.5)),
            "y": _clamp01(item.get("y", 0.5)),
            "label": str(item.get("label", ""))[:80],
            "color": str(item.get("color", "#f59e0b"))[:32],
        })

    arrows: list[dict[str, Any]] = []
    for item in (raw.get("arrows") or [])[:32]:
        if not isinstance(item, dict):
            continue
        arrows.append({
            "x1": _clamp01(item.get("x1", 0.5)),
            "y1": _clamp01(item.get("y1", 0.5)),
            "x2": _clamp01(item.get("x2", 0.5)),
            "y2": _clamp01(item.get("y2", 0.5)),
            "label": str(item.get("label", ""))[:80],
            "color": str(item.get("color", "#f43f5e"))[:32],
        })

    hud_note = raw.get("hud_note")
    return {
        "channel": channel,
        "boxes": boxes,
        "points": points,
        "arrows": arrows,
        "hud_note": str(hud_note)[:200] if hud_note is not None else "",
        "ts": round(float(ts if ts is not None else time.time()), 3),
    }


def decode_overlay_header(header_val: str) -> dict[str, Any] | None:
    """解析可选请求头 X-Overlay-Json（兼容 URL 编码、urlsafe/标准 Base64 与原始 JSON）。"""
    text = (header_val or "").strip()
    if not text or len(text) > 32768:
        return None
    if _proto is not None:
        try:
            return _proto.decode_overlay_header(text)
        except Exception:
            pass
    candidates: list[str] = []
    if text.startswith("{"):
        candidates.append(text)
    unquoted = urllib.parse.unquote(text)
    if unquoted != text:
        candidates.append(unquoted)
    padded = text + "=" * (-len(text) % 4)
    for decoder in (base64.urlsafe_b64decode, base64.b64decode):
        try:
            decoded = decoder(padded.encode("ascii")).decode("utf-8")
            candidates.append(decoded)
        except Exception:
            continue
    for cand in candidates:
        try:
            obj = json.loads(cand)
            if isinstance(obj, dict):
                return obj
        except Exception:
            continue
    return None


# ---------------------------------------------------------------------------
# 3. 多通道最新帧缓冲（支持多客户端 MJPEG Condition 并发唤醒）
# ---------------------------------------------------------------------------

class ChannelBuffer:
    """单个视频通道的最新帧缓冲，供多客户端 MJPEG 与 Live 大脑并发零拷贝读取。"""

    def __init__(self, name: str) -> None:
        self.name = name
        self.cond = threading.Condition()
        self.jpeg: bytes | None = None
        self.seq: int = 0
        self.updated_at: float = 0.0
        self.fps: float = 0.0
        self.reported_fps: float | None = None
        self.width: int | None = None
        self.height: int | None = None
        self.bytes_len: int = 0

    def update(self, jpeg: bytes, reported_fps: float | None = None) -> dict[str, Any]:
        now = time.time()
        size = parse_jpeg_size(jpeg)
        with self.cond:
            if self.updated_at > 0:
                dt_s = max(0.005, now - self.updated_at)
                inst_fps = min(120.0, 1.0 / dt_s)
                self.fps = inst_fps if self.fps <= 0 else (0.75 * self.fps + 0.25 * inst_fps)
            elif reported_fps and reported_fps > 0:
                self.fps = float(reported_fps)
            self.jpeg = jpeg
            self.seq += 1
            self.updated_at = now
            self.bytes_len = len(jpeg)
            if reported_fps is not None and math.isfinite(reported_fps) and reported_fps > 0:
                self.reported_fps = round(float(reported_fps), 2)
            if size is not None:
                self.width, self.height = size
            self.cond.notify_all()
            return self.meta_unlocked(now)

    def meta_unlocked(self, now: float | None = None) -> dict[str, Any]:
        cur = now if now is not None else time.time()
        age_s = round(cur - self.updated_at, 2) if self.updated_at > 0 else None
        return {
            "name": self.name,
            "seq": self.seq,
            "fps": round(self.fps, 1) if self.fps > 0 else (self.reported_fps or 0.0),
            "reported_fps": self.reported_fps,
            "width": self.width,
            "height": self.height,
            "bytes": self.bytes_len,
            "updated_at": round(self.updated_at, 3) if self.updated_at > 0 else None,
            "age_s": age_s,
            "active": bool(self.jpeg is not None and age_s is not None and age_s <= 10.0),
            "stream_url": f"/api/live/stream.mjpg?channel={urllib.parse.quote(self.name)}",
            "frame_url": f"/api/live/frame.jpg?channel={urllib.parse.quote(self.name)}",
        }

    def meta(self) -> dict[str, Any]:
        with self.cond:
            return self.meta_unlocked()

    def latest(self) -> tuple[bytes | None, int, dict[str, Any]]:
        with self.cond:
            return self.jpeg, self.seq, self.meta_unlocked()

    def wait_next(self, last_seq: int, timeout: float, shutdown_event: threading.Event) -> tuple[bytes | None, int]:
        deadline = time.monotonic() + max(0.05, timeout)
        with self.cond:
            while self.seq == last_seq and not shutdown_event.is_set():
                rem = deadline - time.monotonic()
                if rem <= 0:
                    break
                self.cond.wait(timeout=rem)
            return self.jpeg, self.seq

    def notify_shutdown(self) -> None:
        with self.cond:
            self.cond.notify_all()


# ---------------------------------------------------------------------------
# 4. 离线证据与日志体检仓库（纯只读 + 严格路径安全校验）
# ---------------------------------------------------------------------------

class LegacyEvidenceStore:
    """只读读取本地 artifacts/**/judge*.json 评测回放与 logs/* 日志体检（内建通用日志解析器）。"""

    def __init__(self, repo_root: Path) -> None:
        self.root = Path(repo_root).resolve()
        self._lock = threading.RLock()
        self._arena_frames: dict[str, Path] | None = None
        self._arena_cache: dict[str, Any] | None = None
        self._arena_cache_mono: float = 0.0
        self._arena_cache_ttl_s: float = 10.0
        self._artifacts_mtime_ns: int = -1
        self._latte_parser: Callable[[str], dict[str, Any]] | None = None
        self._parser_loaded = False

    def _walk_safe_files(self, folder: str, predicate: Callable[[str], bool]):
        base = self.root / folder
        if not is_path_within(self.root, base, directory=True):
            return
        pending = [base]
        while pending:
            parent = pending.pop()
            try:
                with os.scandir(parent) as entries:
                    items = sorted(entries, key=lambda e: e.name)
            except OSError:
                continue
            for item in items:
                if item.name in {".git", "__pycache__", "robot_monitor", "blackbox", "node_modules"}:
                    continue
                try:
                    if item.is_dir(follow_symlinks=False):
                        st = item.stat(follow_symlinks=False)
                        attrs = getattr(st, "st_file_attributes", 0)
                        if not (attrs & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)):
                            pending.append(parent / item.name)
                    elif predicate(item.name.lower()):
                        candidate = parent / item.name
                        if is_path_within(self.root, candidate, directory=False):
                            yield candidate
                except OSError:
                    continue

    def _get_latte_parser(self) -> Callable[[str], dict[str, Any]]:
        if self._parser_loaded and self._latte_parser is not None:
            return self._latte_parser
        path = self.root / "tools" / "parse_latte_v2_log.py"
        if is_path_within(self.root, path, directory=False):
            spec = importlib.util.spec_from_file_location("embodied_hub_legacy_latte", path)
            if spec is not None and spec.loader is not None:
                mod = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(mod)
                fn = getattr(mod, "parse_latte_v2_log", None)
                if callable(fn):
                    self._latte_parser = fn
                    self._parser_loaded = True
                    return fn
        from embodied_hub.log_parser import parse_robot_log

        self._latte_parser = parse_robot_log
        self._parser_loaded = True
        return parse_robot_log

    def _parse_judge_run(self, path: Path, raw: Any, accepted: dict[str, Path]) -> dict[str, Any]:
        if not isinstance(raw, dict) or not isinstance(raw.get("gates"), dict):
            raise ValueError("invalid judge json")
        flags = raw["gates"]
        if not any(k in flags for k in LEGACY_GATES):
            raise ValueError("no matching gate keys")
        gates = {k: flags[k] if type(flags.get(k)) is bool else None for k in LEGACY_GATES}
        seed = raw.get("seed")
        if type(seed) is not int or not (0 <= seed < 10**20):
            seed = None
        folder = path.parent / "frames"
        if seed is not None:
            for cand in (folder / f"seed_{seed}", folder / str(seed)):
                if is_path_within(self.root, cand, directory=True):
                    folder = cand
                    break
        frames: list[dict[str, Any]] = []
        actions = raw.get("action_history")
        if not isinstance(actions, list):
            actions = []
        if is_path_within(self.root, folder, directory=True):
            for p in folder.iterdir():
                m = _STEP_FRAME_RE.fullmatch(p.name)
                if not m or not is_path_within(self.root, p, directory=False):
                    continue
                step = int(m.group(1))
                label = actions[step] if step < len(actions) else None
                key = p.relative_to(self.root).as_posix()
                accepted[key] = p
                frames.append({
                    "path": key,
                    "step": step,
                    "action": label[:120] if isinstance(label, str) else "",
                })
        frames.sort(key=lambda item: item["step"])
        raw_metrics = raw.get("final_metrics")
        metrics = {k: _safe_number(v) for k, v in raw_metrics.items()} if isinstance(raw_metrics, dict) else {}
        verdict = raw.get("VERDICT")
        return {
            "id": path.relative_to(self.root).as_posix(),
            "seed": seed,
            "verdict": verdict if verdict in ("PASS", "FAIL") else "UNKNOWN",
            "passed": sum(v is True for v in gates.values()),
            "gates": gates,
            "final_metrics": metrics,
            "sim_time_s": _safe_number(raw.get("sim_time_s")),
            "total_actions": _safe_number(raw.get("total_actions")),
            "frames": frames,
        }

    def scan_arena_runs(self, *, force: bool = False) -> dict[str, Any]:
        with self._lock:
            now_mono = time.monotonic()
            art_dir = self.root / "artifacts"
            try:
                cur_mtime = art_dir.lstat().st_mtime_ns if art_dir.exists() else -1
            except OSError:
                cur_mtime = -1
            if (
                not force
                and self._arena_cache is not None
                and cur_mtime == self._artifacts_mtime_ns
                and (now_mono - self._arena_cache_mono) < self._arena_cache_ttl_s
            ):
                return dict(self._arena_cache)

            runs: list[dict[str, Any]] = []
            accepted: dict[str, Path] = {}
            skipped = 0
            for path in self._walk_safe_files(
                "artifacts", lambda name: name.startswith("judge") and name.endswith(".json")
            ):
                try:
                    raw = json.loads(safe_read_file(self.root, path, MAX_LOG_BYTES).decode("utf-8-sig"))
                    runs.append(self._parse_judge_run(path, raw, accepted))
                except (OSError, Problem, ValueError, TypeError, RecursionError):
                    skipped += 1
            runs.sort(key=lambda item: (item["seed"] or 0, item["id"]))
            self._arena_frames = accepted
            payload = {"runs": runs, "gate_specs": LEGACY_GATES, "skipped": skipped}
            self._arena_cache = payload
            self._arena_cache_mono = now_mono
            self._artifacts_mtime_ns = cur_mtime
            return dict(payload)

    def read_arena_frame(self, rel_path: str) -> bytes:
        if not isinstance(rel_path, str) or not rel_path or ".." in rel_path or "\\" in rel_path:
            raise Problem(403, "仅允许读取已登记回放帧")
        with self._lock:
            if self._arena_frames is None:
                self.scan_arena_runs()
            target = (self._arena_frames or {}).get(rel_path)
        if target is None:
            raise Problem(403, "仅允许读取已登记回放帧")
        data = safe_read_file(self.root, target, MAX_LEGACY_FRAME_BYTES)
        if not data.startswith(b"\x89PNG\r\n\x1a\n"):
            raise Problem(415, "非有效 PNG 回放帧")
        return data

    def list_log_files(self) -> dict[str, Path]:
        return {
            p.relative_to(self.root).as_posix(): p
            for p in self._walk_safe_files("logs", lambda name: name.endswith((".txt", ".log")))
        }

    def parse_log(self, body: Any) -> dict[str, Any]:
        if not isinstance(body, dict) or set(body) not in ({"text"}, {"path"}):
            raise Problem(400, "仅接受 text 或 path 字段")
        if "path" in body:
            name = body["path"]
            index = self.list_log_files()
            if not isinstance(name, str) or ".." in name or name not in index:
                raise Problem(403, "仅允许读取 logs 目录中登记的日志文件")
            raw_bytes = safe_read_file(self.root, index[name], MAX_LOG_BYTES)
            try:
                text = raw_bytes.decode("utf-8-sig")
            except UnicodeDecodeError:
                text = raw_bytes.decode("gb18030", errors="replace")
        else:
            text = body["text"]
        if not isinstance(text, str) or not text.strip():
            raise Problem(400, "请提供非空日志内容")
        if len(text.encode("utf-8")) > MAX_LOG_BYTES or any(len(ln) > 16384 for ln in text.splitlines()):
            raise Problem(413, "日志超出 2 MiB 或单行超过 16384 字符")
        parser = self._get_latte_parser()
        return parser(text)


# ---------------------------------------------------------------------------
# 5. 中控台核心会话状态机 + 黑匣子自动落盘 + SSE 事件总线
# ---------------------------------------------------------------------------

class HubState:
    """线程安全的纯数据驱动中控台状态中心。"""

    def __init__(self, repo_root: Path | str, blackbox_dir: Path | str | None = None) -> None:
        self.repo_root = Path(repo_root).resolve()
        default_bb = Path(__file__).resolve().parent / "blackbox"
        self.blackbox_dir = Path(blackbox_dir).resolve() if blackbox_dir else default_bb.resolve()
        self.blackbox_dir.mkdir(parents=True, exist_ok=True)

        self.legacy = LegacyEvidenceStore(self.repo_root)
        self.shutdown_event = threading.Event()

        self._lock = threading.RLock()
        self._blackbox_cache_ttl_s: float = 4.0
        self._blackbox_cache_gen: int = 0
        self._blackbox_list_cache: list[dict[str, Any]] | None = None
        self._blackbox_list_cache_mono: float = 0.0
        self._blackbox_dir_mtime_ns: int = -1
        self._channels: dict[str, ChannelBuffer] = {}
        self._subscribers: set[queue.Queue[tuple[str, dict[str, Any]] | None]] = set()
        self._sub_lock = threading.Lock()

        # 当前会话数据
        self._session: dict[str, Any] | None = None
        self._steps: list[dict[str, Any]] = []
        self._step_map: dict[str, dict[str, Any]] = {}
        self._metrics: dict[str, dict[str, Any]] = {}
        self._metric_history: dict[str, deque[dict[str, Any]]] = {}
        self._events: deque[dict[str, Any]] = deque(maxlen=MAX_MEMORY_EVENTS)
        self._overlays: dict[str, dict[str, Any]] = {}
        self._snapshots: list[dict[str, Any]] = []
        self._active_alert: dict[str, Any] | None = None
        self._event_seq: int = 0
        self._alert_count: int = 0
        self._snapshot_seq: int = 0
        self._control_delta: dict[str, Any] = self._make_empty_control_delta(seq=0, session_id=None)
        self._control_delta_history: deque[dict[str, Any]] = deque(maxlen=MAX_CONTROL_DELTA_HISTORY)

        # 外部模块状态回调（调度器、Live 大脑）
        self._scheduler_provider: Callable[[], dict[str, Any]] | None = None
        self._brain_provider: Callable[[], dict[str, Any]] | None = None

    def set_status_providers(
        self,
        *,
        scheduler_provider: Callable[[], dict[str, Any]] | None = None,
        brain_provider: Callable[[], dict[str, Any]] | None = None,
    ) -> None:
        self._scheduler_provider = scheduler_provider
        self._brain_provider = brain_provider

    # ---- SSE 订阅与广播 ----

    def subscribe(self) -> queue.Queue[tuple[str, dict[str, Any]] | None]:
        q: queue.Queue[tuple[str, dict[str, Any]] | None] = queue.Queue(maxsize=MAX_SSE_QUEUE)
        with self._sub_lock:
            self._subscribers.add(q)
        return q

    def unsubscribe(self, q: queue.Queue[tuple[str, dict[str, Any]] | None]) -> None:
        with self._sub_lock:
            self._subscribers.discard(q)

    def publish(self, event_name: str, data: dict[str, Any]) -> None:
        """非阻塞向所有 SSE 订阅者广播；慢客户端自动丢弃最旧消息。"""
        with self._sub_lock:
            subs = list(self._subscribers)
        item = (event_name, data)
        for q in subs:
            try:
                q.put_nowait(item)
            except queue.Full:
                try:
                    q.get_nowait()
                except queue.Empty:
                    pass
                try:
                    q.put_nowait(item)
                except queue.Full:
                    pass

    def close(self) -> None:
        """停服前唤醒全部 MJPEG 与 SSE 长连接线程。"""
        self.shutdown_event.set()
        with self._lock:
            chans = list(self._channels.values())
        for ch in chans:
            ch.notify_shutdown()
        with self._sub_lock:
            subs = list(self._subscribers)
        for q in subs:
            try:
                q.put_nowait(None)
            except queue.Full:
                try:
                    q.get_nowait()
                    q.put_nowait(None)
                except Exception:
                    pass

    # ---- 内部黑匣子落盘工具 ----

    def _session_dir(self, session_id: str) -> Path:
        safe_sid = validate_safe_id(session_id, "session_id")
        return self.blackbox_dir / safe_sid

    @staticmethod
    def _make_empty_control_delta(
        *,
        seq: int,
        session_id: str | None,
        updated_at: str | None = None,
        last_source: str | None = None,
        last_reason: str = "",
    ) -> dict[str, Any]:
        return {
            "seq": int(seq),
            "session_id": session_id,
            "dx_mm": 0.0,
            "dy_mm": 0.0,
            "dz_mm": 0.0,
            "delta_deg": 0.0,
            "phase_override": None,
            "estop": False,
            "updated_at": updated_at,
            "last_source": last_source,
            "last_reason": last_reason,
        }

    def _control_delta_snapshot_unlocked(self) -> dict[str, Any]:
        snap = dict(self._control_delta)
        snap["history"] = list(self._control_delta_history)
        return snap

    def _persist_session_json_unlocked(self) -> None:
        if not self._session:
            return
        sid = self._session["session_id"]
        sdir = self._session_dir(sid)
        sdir.mkdir(parents=True, exist_ok=True)
        (sdir / "snapshots").mkdir(parents=True, exist_ok=True)
        doc = {
            "session": dict(self._session),
            "steps": list(self._steps),
            "snapshots": list(self._snapshots),
            "active_alert": dict(self._active_alert) if self._active_alert else None,
            "channels": sorted(self._channels.keys()),
            "event_count": self._event_seq,
            "alert_count": self._alert_count,
        }
        _atomic_write_json(sdir / "session.json", doc)
        self._blackbox_cache_gen += 1
        self._blackbox_list_cache = None

    def _append_jsonl_unlocked(self, filename: str, record: dict[str, Any]) -> None:
        if not self._session:
            return
        sid = self._session["session_id"]
        sdir = self._session_dir(sid)
        sdir.mkdir(parents=True, exist_ok=True)
        line = json.dumps(record, ensure_ascii=False, allow_nan=False) + "\n"
        with (sdir / filename).open("a", encoding="utf-8") as fh:
            fh.write(line)

    def _ensure_session_unlocked(
        self,
        session_id: str | None = None,
        *,
        task_name: str = "实时遥测会话",
        source: str = "live_stream",
    ) -> dict[str, Any]:
        if session_id:
            sid = validate_safe_id(session_id, "session_id")
            if self._session is not None and self._session["session_id"] == sid:
                return self._session
            return self._start_new_session_unlocked(sid, task_name=task_name, source=source)
        if self._session is None:
            sid = f"{dt.datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
            return self._start_new_session_unlocked(sid, task_name=task_name, source=source)
        return self._session

    def _start_new_session_unlocked(
        self,
        session_id: str,
        *,
        task_name: str,
        source: str,
        steps: list[dict[str, Any]] | None = None,
        meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        # 结束旧会话的持久化时间戳
        if self._session is not None and self._session["session_id"] != session_id:
            self._session["ended_at"] = _now_iso()
            if self._session.get("status") == "running":
                self._session["status"] = "completed"
            self._persist_session_json_unlocked()

        now_iso = _now_iso()
        self._session = {
            "session_id": session_id,
            "task_name": str(task_name or "未命名任务")[:120],
            "source": str(source or "unknown")[:80],
            "started_at": now_iso,
            "updated_at": now_iso,
            "ended_at": None,
            "status": "running",
            "meta": dict(meta) if isinstance(meta, dict) else {},
        }
        self._steps = []
        self._step_map = {}
        self._metrics = {}
        self._metric_history = {}
        self._events = deque(maxlen=MAX_MEMORY_EVENTS)
        self._overlays = {}
        self._snapshots = []
        self._active_alert = None
        self._event_seq = 0
        self._alert_count = 0
        self._snapshot_seq = 0
        # 新会话启动时自动归零实时微调偏置（递增 seq 便于轮询仿真器立刻感知归零）
        next_seq = int(self._control_delta.get("seq", 0)) + 1
        self._control_delta = self._make_empty_control_delta(
            seq=next_seq,
            session_id=session_id,
            updated_at=now_iso,
            last_source="session_init",
            last_reason="新会话启动自动归零",
        )
        self._control_delta_history.clear()

        if isinstance(steps, list):
            for idx, item in enumerate(steps[:64]):
                if not isinstance(item, dict):
                    continue
                st_id = str(item.get("id") or item.get("step_id") or f"step_{idx + 1}")[:64]
                rec = {
                    "id": st_id,
                    "label": str(item.get("label") or st_id)[:120],
                    "status": self._normalize_step_status(item.get("status", "pending")),
                    "detail": str(item.get("detail", ""))[:240],
                    "updated_at": now_iso,
                }
                self._steps.append(rec)
                self._step_map[st_id] = rec

        self._persist_session_json_unlocked()
        return self._session

    @staticmethod
    def _normalize_step_status(val: Any) -> str:
        text = str(val or "pending").strip().lower()
        return text if text in ("pending", "running", "done", "warn", "error") else "pending"

    @staticmethod
    def _normalize_level(val: Any, allow_estop: bool = False) -> str:
        text = str(val or "info").strip().lower()
        allowed = {"info", "warn", "error", "ok"}
        if allow_estop:
            allowed.add("estop")
        return text if text in allowed else "info"

    # ---- 公共写接口（推流入口） ----

    def start_or_update_session(self, body: dict[str, Any]) -> dict[str, Any]:
        """处理 POST /api/live/session。"""
        if not isinstance(body, dict):
            raise Problem(400, "请求体必须为 JSON 对象")
        raw_sid = body.get("session_id")
        sid = validate_safe_id(raw_sid, "session_id") if raw_sid else (
            f"{dt.datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
        )
        task_name = str(body.get("task_name") or "未命名任务")[:120]
        source = str(body.get("source") or "unknown")[:80]
        steps = body.get("steps")
        meta = body.get("meta")

        with self._lock:
            if self._session is not None and self._session["session_id"] == sid:
                self._session["task_name"] = task_name
                self._session["source"] = source
                self._session["updated_at"] = _now_iso()
                if isinstance(meta, dict):
                    self._session["meta"].update(meta)
                if isinstance(steps, list):
                    self._steps = []
                    self._step_map = {}
                    for idx, item in enumerate(steps[:64]):
                        if not isinstance(item, dict):
                            continue
                        st_id = str(item.get("id") or item.get("step_id") or f"step_{idx + 1}")[:64]
                        rec = {
                            "id": st_id,
                            "label": str(item.get("label") or st_id)[:120],
                            "status": self._normalize_step_status(item.get("status", "pending")),
                            "detail": str(item.get("detail", ""))[:240],
                            "updated_at": self._session["updated_at"],
                        }
                        self._steps.append(rec)
                        self._step_map[st_id] = rec
                self._persist_session_json_unlocked()
            else:
                self._start_new_session_unlocked(
                    sid,
                    task_name=task_name,
                    source=source,
                    steps=steps if isinstance(steps, list) else None,
                    meta=meta if isinstance(meta, dict) else None,
                )
            session_copy = dict(self._session)

        self.publish("state_patch", self.get_full_state())
        return {"ok": True, "session_id": sid, "session": session_copy}

    def finish_session(self, status: str = "completed", reason: str | None = None) -> dict[str, Any] | None:
        """在受控技能退出或停止时将活跃会话从 running 收敛为终态，消除假暂停/幽灵运行态。"""
        norm_st = str(status or "completed").strip().lower()
        if norm_st not in ("completed", "stopped", "failed", "estop"):
            norm_st = "completed"
        updated: dict[str, Any] | None = None
        with self._lock:
            if self._session is None or self._session.get("status") != "running":
                return None
            now_iso = _now_iso()
            self._session["status"] = norm_st
            self._session["ended_at"] = now_iso
            self._session["updated_at"] = now_iso
            if reason:
                self._session["end_reason"] = str(reason)[:240]
            if norm_st == "completed":
                # 若子进程退出码 0 正常完成但尾部步骤状态尚未回写，自动收敛防止进度条卡死
                for st in self._steps:
                    if st.get("status") == "running":
                        st["status"] = "done"
                        st["updated_at"] = now_iso
            self._persist_session_json_unlocked()
            updated = dict(self._session)
        self.publish("state_patch", self.get_full_state())
        return updated

    def push_frame(
        self,
        channel: str,
        jpeg_bytes: bytes,
        *,
        session_id: str | None = None,
        reported_fps: float | None = None,
        overlay: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """处理 POST /api/live/frame。"""
        ch_name = validate_safe_id(channel or "head", "channel", is_channel=True)
        if not jpeg_bytes:
            raise Problem(400, "视频帧内容为空")
        if len(jpeg_bytes) > MAX_FRAME_BYTES:
            raise Problem(413, f"单帧大小超过 {MAX_FRAME_BYTES // (1024 * 1024)} MiB 限制")
        if not jpeg_bytes.startswith(b"\xff\xd8"):
            raise Problem(415, "帧数据非有效 JPEG 格式（缺少 SOI 魔数）")

        new_channel = False
        with self._lock:
            sess = self._ensure_session_unlocked(session_id, task_name="实时视频流", source="frame_push")
            sid = sess["session_id"]
            sess["updated_at"] = _now_iso()
            buf = self._channels.get(ch_name)
            if buf is None:
                buf = ChannelBuffer(ch_name)
                self._channels[ch_name] = buf
                new_channel = True
                self._persist_session_json_unlocked()

        meta = buf.update(jpeg_bytes, reported_fps=reported_fps)

        overlay_obj: dict[str, Any] | None = None
        if overlay is not None:
            overlay_obj = normalize_overlay(ch_name, overlay)
            with self._lock:
                self._overlays[ch_name] = overlay_obj

        if new_channel or overlay_obj is not None:
            self.publish("state_patch", self.get_full_state())

        return {
            "ok": True,
            "session_id": sid,
            "channel": ch_name,
            "seq": meta["seq"],
            "bytes": meta["bytes"],
            "fps": meta["fps"],
            "width": meta["width"],
            "height": meta["height"],
        }

    def _save_snapshot_unlocked(
        self,
        *,
        data: bytes,
        mime: str,
        tag: str,
        caption: str,
        severity: str = "info",
        channel: str | None = None,
        step_id: str | None = None,
        ts: float | None = None,
    ) -> dict[str, Any]:
        sess = self._ensure_session_unlocked()
        sid = sess["session_id"]
        ext = ".png" if mime == "image/png" else ".jpg"
        self._snapshot_seq += 1
        safe_tag = re.sub(r"[^A-Za-z0-9_-]+", "_", str(tag or "snap"))[:32].strip("_") or "snap"
        snap_id = f"snap_{self._snapshot_seq:04d}_{safe_tag}{ext}"
        snap_dir = self._session_dir(sid) / "snapshots"
        snap_dir.mkdir(parents=True, exist_ok=True)
        snap_path = snap_dir / snap_id
        with snap_path.open("wb") as fh:
            fh.write(data)

        record = {
            "id": snap_id,
            "session_id": sid,
            "tag": str(tag or "snapshot")[:64],
            "caption": str(caption or "")[:240],
            "severity": self._normalize_level(severity, allow_estop=True),
            "mime": mime,
            "channel": channel,
            "step_id": step_id,
            "bytes": len(data),
            "ts": round(float(ts if ts is not None else time.time()), 3),
            "time": _now_iso(),
            "url": f"/api/live/snapshot?session_id={urllib.parse.quote(sid)}&id={urllib.parse.quote(snap_id)}",
        }
        self._snapshots.append(record)
        if len(self._snapshots) > 200:
            self._snapshots = self._snapshots[-200:]
        self._persist_session_json_unlocked()
        return record

    def ingest_event(self, body: dict[str, Any]) -> dict[str, Any]:
        """处理 POST /api/live/event（支持 metric / step / event / image / overlay）。"""
        if not isinstance(body, dict):
            raise Problem(400, "事件体必须为 JSON 对象")
        kind = str(body.get("kind") or "").strip().lower()
        if kind not in ("metric", "step", "event", "image", "overlay"):
            raise Problem(400, f"不支持的事件类型 kind={kind!r}")
        payload = body.get("payload")
        if not isinstance(payload, dict):
            raise Problem(400, "payload 必须为 JSON 对象")

        raw_ts = _safe_number(body.get("ts"))
        ts = round(float(raw_ts if raw_ts is not None else time.time()), 3)
        raw_sid = body.get("session_id")

        if kind == "metric":
            return self._handle_metric(raw_sid, payload, ts)
        if kind == "step":
            return self._handle_step(raw_sid, payload, ts)
        if kind == "event":
            return self._handle_event(raw_sid, payload, ts)
        if kind == "image":
            return self._handle_image(raw_sid, payload, ts)
        return self._handle_overlay(raw_sid, payload, ts)

    def _handle_metric(self, session_id: str | None, payload: dict[str, Any], ts: float) -> dict[str, Any]:
        items = payload.get("items")
        if items is None and "key" in payload:
            items = [payload]
        if not isinstance(items, list) or not items:
            raise Problem(400, "metric payload 需要非空 items 列表")

        updated: list[dict[str, Any]] = []
        with self._lock:
            sess = self._ensure_session_unlocked(session_id)
            sid = sess["session_id"]
            sess["updated_at"] = _now_iso()
            for item in items[:64]:
                if not isinstance(item, dict) or not item.get("key"):
                    continue
                key = str(item["key"]).strip()[:64]
                val = item.get("value")
                num = _safe_number(val)
                clean_val: Any = num if num is not None else (str(val)[:64] if val is not None else None)
                level = str(item.get("level") or "ok").strip().lower()
                if level not in ("ok", "warn", "error"):
                    level = "ok"
                rec = {
                    "key": key,
                    "label": str(item.get("label") or key)[:80],
                    "value": clean_val,
                    "unit": str(item.get("unit") or "")[:24],
                    "expect": str(item.get("expect") or "")[:64],
                    "level": level,
                    "ts": ts,
                }
                self._metrics[key] = rec
                hist = self._metric_history.setdefault(key, deque(maxlen=MAX_METRIC_HISTORY))
                if num is not None:
                    hist.append({"ts": ts, "value": num, "level": level})
                updated.append(rec)
            if updated:
                self._append_jsonl_unlocked("metrics.jsonl", {"ts": ts, "items": updated})

        self.publish("state_patch", self.get_full_state())
        return {"ok": True, "session_id": sid, "kind": "metric", "count": len(updated)}

    def _handle_step(self, session_id: str | None, payload: dict[str, Any], ts: float) -> dict[str, Any]:
        step_id = str(payload.get("step_id") or payload.get("id") or "").strip()[:64]
        if not step_id:
            raise Problem(400, "step payload 缺少 step_id")
        status = self._normalize_step_status(payload.get("status"))
        detail = str(payload.get("detail") or "")[:240]
        label = payload.get("label")

        with self._lock:
            sess = self._ensure_session_unlocked(session_id)
            sid = sess["session_id"]
            now_iso = _now_iso()
            sess["updated_at"] = now_iso
            rec = self._step_map.get(step_id)
            if rec is None:
                rec = {
                    "id": step_id,
                    "label": str(label or step_id)[:120],
                    "status": status,
                    "detail": detail,
                    "updated_at": now_iso,
                }
                self._steps.append(rec)
                self._step_map[step_id] = rec
            else:
                if label:
                    rec["label"] = str(label)[:120]
                rec["status"] = status
                if detail or "detail" in payload:
                    rec["detail"] = detail
                rec["updated_at"] = now_iso
            self._persist_session_json_unlocked()
            self._append_jsonl_unlocked("events.jsonl", {
                "ts": ts,
                "time": now_iso,
                "kind": "step",
                "step_id": step_id,
                "label": rec["label"],
                "status": status,
                "detail": rec["detail"],
            })

        self.publish("state_patch", self.get_full_state())
        return {"ok": True, "session_id": sid, "kind": "step", "step": dict(rec)}

    def _handle_event(self, session_id: str | None, payload: dict[str, Any], ts: float) -> dict[str, Any]:
        level = self._normalize_level(payload.get("level", "info"), allow_estop=True)
        title = str(payload.get("title") or "").strip()[:160]
        if not title:
            raise Problem(400, "event payload 缺少 title")
        reason = str(payload.get("reason") or "")[:400]
        hint = str(payload.get("hint") or "")[:400]
        step_id = str(payload.get("step_id") or "")[:64] or None
        source = str(payload.get("source") or "telemetry")[:64]
        capture_channel = payload.get("capture_channel")

        # 若要求自动抓拍通道当前帧，通过线程安全接口读取最新 JPEG 字节
        captured_bytes: bytes | None = None
        captured_ch_name: str | None = None
        if isinstance(capture_channel, str) and capture_channel.strip():
            try:
                captured_ch_name = validate_safe_id(capture_channel, "capture_channel", is_channel=True)
                buf = self.get_channel(captured_ch_name, create=False)
                if buf is not None:
                    jpeg, _, _ = buf.latest()
                    if jpeg is not None:
                        captured_bytes = jpeg
            except Problem:
                captured_ch_name = None

        with self._lock:
            sess = self._ensure_session_unlocked(session_id)
            sid = sess["session_id"]
            now_iso = _now_iso()
            sess["updated_at"] = now_iso
            if level == "estop":
                sess["status"] = "estop"

            snap_rec: dict[str, Any] | None = None
            if captured_bytes is not None:
                snap_rec = self._save_snapshot_unlocked(
                    data=captured_bytes,
                    mime="image/jpeg",
                    tag=f"{level}_{captured_ch_name or 'frame'}",
                    caption=title,
                    severity=level,
                    channel=captured_ch_name,
                    step_id=step_id,
                    ts=ts,
                )

            self._event_seq += 1
            ev = {
                "id": f"ev_{self._event_seq:05d}",
                "seq": self._event_seq,
                "ts": ts,
                "time": now_iso,
                "kind": "event",
                "level": level,
                "title": title,
                "reason": reason,
                "hint": hint,
                "step_id": step_id,
                "source": source,
                "snapshot_id": snap_rec["id"] if snap_rec else None,
                "snapshot_url": snap_rec["url"] if snap_rec else None,
            }
            self._events.append(ev)
            self._append_jsonl_unlocked("events.jsonl", ev)

            if level in ("warn", "error", "estop"):
                self._alert_count += 1
                # 安全红线：在红屏 E-STOP 未被人工显式解除前，严禁低级别 warn/error 降级覆盖 active_alert
                if level == "estop" or not (self._active_alert and self._active_alert.get("level") == "estop"):
                    self._active_alert = dict(ev)
                if level == "estop" and not self._control_delta.get("estop"):
                    self._control_delta["estop"] = True
                    self._control_delta["seq"] = int(self._control_delta.get("seq", 0)) + 1
                    self._control_delta["session_id"] = sid
                    self._control_delta["updated_at"] = now_iso
                    self._control_delta["last_source"] = source
                    self._control_delta["last_reason"] = reason or title
                    self._control_delta_history.append({
                        "seq": self._control_delta["seq"],
                        "ts": ts,
                        "time": now_iso,
                        "source": source,
                        "reason": reason or title,
                        "reset": False,
                        "step": {"dx_mm": 0.0, "dy_mm": 0.0, "dz_mm": 0.0, "delta_deg": 0.0},
                        "applied": {
                            "dx_mm": self._control_delta["dx_mm"],
                            "dy_mm": self._control_delta["dy_mm"],
                            "dz_mm": self._control_delta["dz_mm"],
                            "delta_deg": self._control_delta["delta_deg"],
                        },
                        "phase_override": self._control_delta["phase_override"],
                        "estop": True,
                    })
                self._persist_session_json_unlocked()
            elif payload.get("clear_alert"):
                self._active_alert = None
                self._persist_session_json_unlocked()
            delta_for_estop = self._control_delta_snapshot_unlocked() if level == "estop" else None

        if delta_for_estop is not None:
            self.publish("control_delta", delta_for_estop)
        self.publish("event", ev)
        self.publish("state_patch", self.get_full_state())
        return {"ok": True, "session_id": sid, "kind": "event", "event": ev}

    def _handle_image(self, session_id: str | None, payload: dict[str, Any], ts: float) -> dict[str, Any]:
        data_b64 = payload.get("data_b64")
        if not isinstance(data_b64, str) or not data_b64.strip():
            raise Problem(400, "image payload 缺少 data_b64")
        clean_b64 = data_b64.strip()
        if clean_b64.startswith("data:") and "," in clean_b64:
            clean_b64 = clean_b64.split(",", 1)[1].strip()
        if len(clean_b64) > (MAX_SNAPSHOT_BYTES * 4 // 3 + 128):
            raise Problem(413, "快照图片超出 4 MiB 限制")
        try:
            raw = base64.b64decode(clean_b64, validate=False)
        except Exception:
            raise Problem(400, "data_b64 解码失败") from None
        if not raw or len(raw) > MAX_SNAPSHOT_BYTES:
            raise Problem(413, "快照图片为空或超出 4 MiB 限制")

        declared_mime = str(payload.get("mime") or "image/jpeg").strip().lower()
        if raw.startswith(b"\x89PNG\r\n\x1a\n"):
            mime = "image/png"
        elif raw.startswith(b"\xff\xd8"):
            mime = "image/jpeg"
        else:
            raise Problem(415, f"仅支持 JPEG 或 PNG 诊断快照（声明 {declared_mime} 但魔数不匹配）")

        tag = str(payload.get("tag") or "diag")[:64]
        caption = str(payload.get("caption") or tag)[:240]
        severity = str(payload.get("severity") or "info")
        channel = str(payload.get("channel") or "")[:48] or None
        step_id = str(payload.get("step_id") or "")[:64] or None

        with self._lock:
            sess = self._ensure_session_unlocked(session_id)
            sid = sess["session_id"]
            sess["updated_at"] = _now_iso()
            snap = self._save_snapshot_unlocked(
                data=raw,
                mime=mime,
                tag=tag,
                caption=caption,
                severity=severity,
                channel=channel,
                step_id=step_id,
                ts=ts,
            )
            self._append_jsonl_unlocked("events.jsonl", {
                "ts": ts,
                "time": snap["time"],
                "kind": "image",
                "snapshot_id": snap["id"],
                "tag": snap["tag"],
                "caption": snap["caption"],
                "severity": snap["severity"],
                "url": snap["url"],
            })
            # 若存在未挂图的故障告警，顺带挂载最新异常快照
            if (
                self._active_alert is not None
                and not self._active_alert.get("snapshot_id")
                and snap["severity"] in ("warn", "error", "estop")
            ):
                self._active_alert["snapshot_id"] = snap["id"]
                self._active_alert["snapshot_url"] = snap["url"]
                self._persist_session_json_unlocked()

        self.publish("state_patch", self.get_full_state())
        return {"ok": True, "session_id": sid, "kind": "image", "snapshot": snap}

    def _handle_overlay(self, session_id: str | None, payload: dict[str, Any], ts: float) -> dict[str, Any]:
        ch_name = validate_safe_id(payload.get("channel") or "head", "channel", is_channel=True)
        overlay = normalize_overlay(ch_name, payload, ts=ts)
        with self._lock:
            sess = self._ensure_session_unlocked(session_id)
            sid = sess["session_id"]
            sess["updated_at"] = _now_iso()
            self._overlays[ch_name] = overlay
        self.publish("state_patch", self.get_full_state())
        return {"ok": True, "session_id": sid, "kind": "overlay", "overlay": overlay}

    # ---- 内部模块便捷调用（供 scheduler / live_bridge 调用） ----

    def record_system_event(
        self,
        *,
        level: str,
        title: str,
        reason: str = "",
        hint: str = "",
        source: str = "hub",
        step_id: str | None = None,
        capture_channel: str | None = None,
        clear_alert: bool = False,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "level": level,
            "title": title,
            "reason": reason,
            "hint": hint,
            "source": source,
            "clear_alert": clear_alert,
        }
        if step_id:
            payload["step_id"] = step_id
        if capture_channel:
            payload["capture_channel"] = capture_channel
        res = self.ingest_event({"kind": "event", "payload": payload})
        return res["event"]

    def set_overlay(self, channel: str, overlay_payload: dict[str, Any]) -> dict[str, Any]:
        data = dict(overlay_payload)
        data["channel"] = channel
        res = self.ingest_event({"kind": "overlay", "payload": data})
        return res["overlay"]

    def clear_active_alert(self) -> None:
        delta_reset: dict[str, Any] | None = None
        with self._lock:
            self._active_alert = None
            if self._session and self._session.get("status") == "estop":
                self._session["status"] = "running"
            if self._control_delta.get("estop"):
                self._control_delta["estop"] = False
                self._control_delta["seq"] = int(self._control_delta.get("seq", 0)) + 1
                self._control_delta["updated_at"] = _now_iso()
                self._control_delta["last_source"] = "alert_cleared"
                self._control_delta["last_reason"] = "告警复位"
                delta_reset = self._control_delta_snapshot_unlocked()
            self._persist_session_json_unlocked()
        if delta_reset is not None:
            self.publish("control_delta", delta_reset)
        self.publish("state_patch", self.get_full_state())

    # ---- V3 双向闭环实时微调控制偏置 ----

    @staticmethod
    def _parse_delta_float(val: Any, name: str) -> float:
        if val is None:
            return 0.0
        if isinstance(val, bool):
            raise Problem(400, f"参数 {name} 必须为数字，不能是布尔值")
        try:
            num = float(val)
        except (TypeError, ValueError):
            raise Problem(400, f"参数 {name} 不是合法数字: {val!r}") from None
        if not math.isfinite(num):
            raise Problem(400, f"参数 {name} 必须为有限数值")
        return num

    def get_control_delta(self) -> dict[str, Any]:
        """线程安全读取当前实时控制微调偏置（供模拟器 5~10Hz 轮询与前端展示）。"""
        with self._lock:
            return self._control_delta_snapshot_unlocked()

    def apply_control_delta(
        self,
        *,
        dx_mm: float = 0.0,
        dy_mm: float = 0.0,
        dz_mm: float = 0.0,
        delta_deg: float = 0.0,
        phase_override: str | None = None,
        estop: bool | None = None,
        reset: bool = False,
        source: str = "operator",
        reason: str = "",
        clamp_step: bool = True,
    ) -> dict[str, Any]:
        """线程安全增量叠加实时微调偏置并执行单步+累计总限幅硬护栏，随后广播 SSE。"""
        step_dx = self._parse_delta_float(dx_mm, "dx_mm")
        step_dy = self._parse_delta_float(dy_mm, "dy_mm")
        step_dz = self._parse_delta_float(dz_mm, "dz_mm")
        step_deg = self._parse_delta_float(delta_deg, "delta_deg")

        if clamp_step:
            step_dx = max(-CONTROL_STEP_XY_MM, min(CONTROL_STEP_XY_MM, step_dx))
            step_dy = max(-CONTROL_STEP_XY_MM, min(CONTROL_STEP_XY_MM, step_dy))
            step_dz = max(-CONTROL_STEP_Z_MM, min(CONTROL_STEP_Z_MM, step_dz))
            step_deg = max(-CONTROL_STEP_DEG, min(CONTROL_STEP_DEG, step_deg))

        step_dx = round(step_dx, 2)
        step_dy = round(step_dy, 2)
        step_dz = round(step_dz, 2)
        step_deg = round(step_deg, 2)

        clean_phase: str | None = None
        phase_supplied = False
        if phase_override is not None:
            raw_phase = str(phase_override).strip().lower()
            if raw_phase == "" or raw_phase == "none":
                phase_supplied = True
                clean_phase = None
            elif raw_phase in ALLOWED_PHASE_OVERRIDES:
                phase_supplied = True
                clean_phase = raw_phase
            else:
                raise Problem(
                    400,
                    f"不支持的 phase_override={phase_override!r}，允许列表: {list(ALLOWED_PHASE_OVERRIDES)}",
                )

        if estop is not None and not isinstance(estop, bool):
            raise Problem(400, "estop 必须为布尔值")

        clean_source = str(source or "operator").strip()[:64] or "operator"
        clean_reason = str(reason or "").strip()[:200]
        now_iso = _now_iso()
        now_ts = round(time.time(), 3)

        with self._lock:
            sid = self._session["session_id"] if self._session else self._control_delta.get("session_id")
            cur = self._control_delta
            if reset:
                new_dx = 0.0
                new_dy = 0.0
                new_dz = 0.0
                new_deg = 0.0
                new_phase = clean_phase if phase_supplied else None
                new_estop = bool(estop) if estop is not None else False
            else:
                new_dx = round(max(-CONTROL_TOTAL_XY_MM, min(CONTROL_TOTAL_XY_MM, float(cur["dx_mm"]) + step_dx)), 2)
                new_dy = round(max(-CONTROL_TOTAL_XY_MM, min(CONTROL_TOTAL_XY_MM, float(cur["dy_mm"]) + step_dy)), 2)
                new_dz = round(max(-CONTROL_TOTAL_Z_MM, min(CONTROL_TOTAL_Z_MM, float(cur["dz_mm"]) + step_dz)), 2)
                new_deg = round(max(-CONTROL_TOTAL_DEG, min(CONTROL_TOTAL_DEG, float(cur["delta_deg"]) + step_deg)), 2)
                new_phase = clean_phase if phase_supplied else cur.get("phase_override")
                new_estop = bool(estop) if estop is not None else bool(cur.get("estop", False))

            next_seq = int(cur.get("seq", 0)) + 1
            cur["seq"] = next_seq
            cur["session_id"] = sid
            cur["dx_mm"] = new_dx
            cur["dy_mm"] = new_dy
            cur["dz_mm"] = new_dz
            cur["delta_deg"] = new_deg
            cur["phase_override"] = new_phase
            cur["estop"] = new_estop
            cur["updated_at"] = now_iso
            cur["last_source"] = clean_source
            cur["last_reason"] = clean_reason or ("归零重置" if reset else "")

            hist_item = {
                "seq": next_seq,
                "ts": now_ts,
                "time": now_iso,
                "source": clean_source,
                "reason": cur["last_reason"],
                "reset": bool(reset),
                "step": {"dx_mm": step_dx, "dy_mm": step_dy, "dz_mm": step_dz, "delta_deg": step_deg},
                "applied": {"dx_mm": new_dx, "dy_mm": new_dy, "dz_mm": new_dz, "delta_deg": new_deg},
                "phase_override": new_phase,
                "estop": new_estop,
            }
            self._control_delta_history.append(hist_item)

            if self._session is not None:
                self._session["updated_at"] = now_iso
                self._append_jsonl_unlocked("events.jsonl", {"kind": "control_delta", **hist_item})

            snapshot = self._control_delta_snapshot_unlocked()

        self.publish("control_delta", snapshot)
        self.publish("state_patch", self.get_full_state())
        return snapshot

    # ---- 公共读接口 ----

    def get_channel(self, channel: str, create: bool = False) -> ChannelBuffer | None:
        ch_name = validate_safe_id(channel or "head", "channel", is_channel=True)
        with self._lock:
            buf = self._channels.get(ch_name)
            if buf is None and create:
                buf = ChannelBuffer(ch_name)
                self._channels[ch_name] = buf
            return buf

    def list_channels(self) -> list[dict[str, Any]]:
        with self._lock:
            chans = list(self._channels.values())
        return [c.meta() for c in sorted(chans, key=lambda x: x.name)]

    def get_active_channel_names(self) -> list[str]:
        with self._lock:
            return sorted(self._channels.keys())

    def get_latest_frame(self, channel: str) -> tuple[bytes | None, int, dict[str, Any]]:
        buf = self.get_channel(channel, create=False)
        if buf is None:
            return None, 0, {"name": channel, "seq": 0, "active": False}
        return buf.latest()

    def get_active_session_id(self) -> str | None:
        with self._lock:
            return self._session["session_id"] if self._session else None

    def get_active_alert(self) -> dict[str, Any] | None:
        with self._lock:
            return dict(self._active_alert) if self._active_alert else None

    def get_full_state(self) -> dict[str, Any]:
        """构造 GET /api/live/state 完整快照。"""
        with self._lock:
            session_copy = dict(self._session) if self._session else None
            steps_copy = [dict(s) for s in self._steps]
            metrics_copy = [dict(m) for m in self._metrics.values()]
            history_copy = {k: list(v) for k, v in self._metric_history.items()}
            events_copy = list(self._events)
            snapshots_copy = list(self._snapshots)
            overlays_copy = {k: dict(v) for k, v in self._overlays.items()}
            alert_copy = dict(self._active_alert) if self._active_alert else None
            control_delta_copy = self._control_delta_snapshot_unlocked()

        channels = self.list_channels()
        scheduler_state = self._scheduler_provider() if self._scheduler_provider else {
            "locked": False,
            "running_job": None,
            "estop_active": False,
            "last_job": None,
        }
        brain_state = self._brain_provider() if self._brain_provider else {
            "available": False,
            "running": False,
            "api_key_configured": False,
        }
        return {
            "session": session_copy,
            "channels": channels,
            "steps": steps_copy,
            "metrics": metrics_copy,
            "metric_history": history_copy,
            "events": events_copy,
            "snapshots": snapshots_copy,
            "overlays": overlays_copy,
            "active_alert": alert_copy,
            "control_delta": control_delta_copy,
            "scheduler": scheduler_state,
            "brain": brain_state,
            "server_time": _now_iso(),
        }

    # 契约兼容别名
    get_state_snapshot = get_full_state

    # ---- 黑匣子快照与历史会话读取 ----

    def read_snapshot(self, session_id: str, snap_id: str) -> tuple[bytes, str]:
        safe_sid = validate_safe_id(session_id, "session_id")
        safe_snap = validate_safe_filename(snap_id, "id")
        path = self.blackbox_dir / safe_sid / "snapshots" / safe_snap
        data = safe_read_file(self.blackbox_dir, path, MAX_SNAPSHOT_BYTES)
        if data.startswith(b"\x89PNG\r\n\x1a\n"):
            return data, "image/png"
        if data.startswith(b"\xff\xd8"):
            return data, "image/jpeg"
        raise Problem(415, "非有效图像快照")

    def list_blackbox_sessions(self, *, force: bool = False) -> list[dict[str, Any]]:
        if not is_regular_safe(self.blackbox_dir, directory=True):
            return []
        active_sid = self.get_active_session_id()
        now_mono = time.monotonic()
        try:
            cur_mtime = self.blackbox_dir.lstat().st_mtime_ns
        except OSError:
            cur_mtime = -1

        with self._lock:
            if (
                not force
                and self._blackbox_list_cache is not None
                and cur_mtime == self._blackbox_dir_mtime_ns
                and (now_mono - self._blackbox_list_cache_mono) < self._blackbox_cache_ttl_s
            ):
                return [
                    {**row, "active": row.get("session_id") == active_sid}
                    for row in self._blackbox_list_cache
                ]
            scan_gen = self._blackbox_cache_gen

        sessions: list[dict[str, Any]] = []
        try:
            with os.scandir(self.blackbox_dir) as entries:
                items = list(entries)
        except OSError:
            return []
        for item in items:
            if not _SAFE_ID_RE.fullmatch(item.name) or ".." in item.name:
                continue
            sdir = self.blackbox_dir / item.name
            if not is_path_within(self.blackbox_dir, sdir, directory=True):
                continue
            meta_file = sdir / "session.json"
            if not is_path_within(self.blackbox_dir, meta_file, directory=False):
                continue
            try:
                doc = json.loads(safe_read_file(self.blackbox_dir, meta_file, MAX_LOG_BYTES).decode("utf-8"))
            except (Problem, ValueError, OSError):
                continue
            sess = doc.get("session") if isinstance(doc, dict) else None
            if not isinstance(sess, dict):
                continue
            snaps = doc.get("snapshots") if isinstance(doc.get("snapshots"), list) else []
            alert = doc.get("active_alert") if isinstance(doc.get("active_alert"), dict) else None
            sessions.append({
                "session_id": sess.get("session_id", item.name),
                "task_name": sess.get("task_name", item.name),
                "source": sess.get("source", "unknown"),
                "status": sess.get("status", "completed"),
                "started_at": sess.get("started_at", ""),
                "updated_at": sess.get("updated_at", ""),
                "ended_at": sess.get("ended_at"),
                "active": sess.get("session_id") == active_sid,
                "snapshot_count": len(snaps),
                "event_count": doc.get("event_count", 0),
                "alert_count": doc.get("alert_count", 1 if alert is not None else 0),
                "has_alert": alert is not None,
                "alert_level": alert.get("level") if alert else None,
                "alert_title": alert.get("title") if alert else None,
                "channels": doc.get("channels", []),
            })
        sessions.sort(key=lambda s: (s.get("started_at") or "", s.get("session_id") or ""), reverse=True)
        with self._lock:
            if self._blackbox_cache_gen == scan_gen:
                self._blackbox_list_cache = [dict(row) for row in sessions]
                self._blackbox_list_cache_mono = now_mono
                self._blackbox_dir_mtime_ns = cur_mtime
        return sessions

    def get_blackbox_session(self, session_id: str) -> dict[str, Any]:
        safe_sid = validate_safe_id(session_id, "id")
        sdir = self.blackbox_dir / safe_sid
        if not is_path_within(self.blackbox_dir, sdir, directory=True):
            raise Problem(404, f"找不到黑匣子会话: {safe_sid}")
        meta_file = sdir / "session.json"
        if not is_path_within(self.blackbox_dir, meta_file, directory=False):
            raise Problem(404, f"会话缺少 session.json: {safe_sid}")
        try:
            doc = json.loads(safe_read_file(self.blackbox_dir, meta_file, MAX_LOG_BYTES).decode("utf-8"))
        except ValueError as exc:
            raise Problem(500, f"会话元数据损坏: {exc}") from None

        events: list[dict[str, Any]] = []
        ev_file = sdir / "events.jsonl"
        if is_path_within(self.blackbox_dir, ev_file, directory=False):
            try:
                raw_ev = safe_read_file(self.blackbox_dir, ev_file, MAX_LOG_BYTES * 2).decode("utf-8", errors="replace")
                for line in raw_ev.splitlines()[-1000:]:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        events.append(json.loads(line))
                    except ValueError:
                        continue
            except Problem:
                pass

        metrics_latest: dict[str, dict[str, Any]] = {}
        metric_history: dict[str, list[dict[str, Any]]] = {}
        m_file = sdir / "metrics.jsonl"
        if is_path_within(self.blackbox_dir, m_file, directory=False):
            try:
                raw_m = safe_read_file(self.blackbox_dir, m_file, MAX_LOG_BYTES * 2).decode("utf-8", errors="replace")
                for line in raw_m.splitlines()[-2000:]:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        row = json.loads(line)
                    except ValueError:
                        continue
                    ts = row.get("ts")
                    for item in row.get("items") or []:
                        if not isinstance(item, dict) or not item.get("key"):
                            continue
                        k = str(item["key"])
                        metrics_latest[k] = item
                        num = _safe_number(item.get("value"))
                        if num is not None:
                            arr = metric_history.setdefault(k, [])
                            arr.append({"ts": item.get("ts", ts), "value": num, "level": item.get("level", "ok")})
                            if len(arr) > MAX_METRIC_HISTORY:
                                del arr[:-MAX_METRIC_HISTORY]
            except Problem:
                pass

        return {
            "session": doc.get("session"),
            "steps": doc.get("steps", []),
            "active_alert": doc.get("active_alert"),
            "channels": doc.get("channels", []),
            "snapshots": doc.get("snapshots", []),
            "events": events,
            "metrics": list(metrics_latest.values()),
            "metric_history": metric_history,
        }
