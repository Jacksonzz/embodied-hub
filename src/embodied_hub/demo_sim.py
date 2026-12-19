"""Embodied Hub 零硬件多视角具身操作演示推流器。

设计目标：
- 让任何开发者无需连接实体机器人或下载大型模型资产，即可在 10 秒内体验
  Embodied Hub 的三路实时视频墙（head / left_wrist / right_wrist）、
  动态步骤胶囊、6 列遥测指标卡、HUD 叠加层、黑匣子复盘、拟真故障快照，
  以及与网页微调条 / AI 视觉大脑双向联动的 `control_delta` 实时闭环控制。
- 安装 Pillow 时自动渲染高清三视角实验室模拟画面；未安装任何第三方视觉库时，
  自动回退纯 Python 标准库生成有效 JPEG 帧，保证零依赖随时可跑。
"""
from __future__ import annotations

import argparse
import http.client
from io import BytesIO
import json
import math
import signal
import threading
import time
from typing import Any
from urllib.parse import urlsplit

from embodied_hub.protocol import (
    DEFAULT_HUB_PORT,
    make_overlay_arrow,
    make_overlay_box,
    make_overlay_point,
)
from embodied_hub.state import make_placeholder_jpeg
from embodied_hub.telemetry import LiveTelemetryClient

try:
    from PIL import Image, ImageDraw  # type: ignore[import-not-found]
except Exception:
    Image = None  # type: ignore[assignment]
    ImageDraw = None  # type: ignore[assignment]


DEMO_STEPS: list[dict[str, str]] = [
    {"id": "s1_detect", "label": "Target Localization"},
    {"id": "s2_approach", "label": "Safe Approach"},
    {"id": "s3_grasp", "label": "Force-Gated Grasp"},
    {"id": "s4_align", "label": "Visual Servo Align"},
    {"id": "s5_execute", "label": "Precision Task"},
    {"id": "s6_release", "label": "Closed-Loop Release"},
]


def _clamp(val: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, float(val)))


def _lerp(a: float, b: float, t: float) -> float:
    return a + (b - a) * _clamp(t, 0.0, 1.0)


class ControlDeltaPoller:
    """后台非阻塞轮询 `/api/live/control_delta`，实现网页/AI 大脑到仿真器的实时闭环微调与急停冻结。"""

    def __init__(
        self,
        monitor_url: str,
        *,
        enabled: bool = True,
        interval_s: float = 0.20,
        timeout_s: float = 0.25,
    ) -> None:
        self._url = (monitor_url or "").strip().rstrip("/")
        self._enabled = bool(enabled and self._url)
        self._interval = max(0.05, float(interval_s))
        self._timeout = max(0.1, float(timeout_s))
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._state: dict[str, Any] = {
            "dx_mm": 0.0,
            "dy_mm": 0.0,
            "dz_mm": 0.0,
            "delta_deg": 0.0,
            "phase_override": None,
            "estop": False,
            "seq": 0,
        }
        self._thread: threading.Thread | None = None
        if self._enabled:
            self._thread = threading.Thread(target=self._loop, name="demo-control-delta-poller", daemon=True)
            self._thread.start()

    def _loop(self) -> None:
        parsed = urlsplit(self._url)
        host = parsed.hostname or "127.0.0.1"
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        prefix = parsed.path.rstrip("/")
        conn_cls = http.client.HTTPSConnection if parsed.scheme == "https" else http.client.HTTPConnection
        while not self._stop.is_set():
            conn: http.client.HTTPConnection | None = None
            try:
                conn = conn_cls(host, port, timeout=self._timeout)
                conn.request("GET", f"{prefix}/api/live/control_delta", headers={"Accept": "application/json"})
                resp = conn.getresponse()
                raw = resp.read(64 * 1024)
                if 200 <= resp.status < 300 and raw:
                    doc = json.loads(raw.decode("utf-8", errors="replace"))
                    if isinstance(doc, dict):
                        with self._lock:
                            for k in ("dx_mm", "dy_mm", "dz_mm", "delta_deg"):
                                if isinstance(doc.get(k), (int, float)) and math.isfinite(doc[k]):
                                    self._state[k] = float(doc[k])
                            self._state["phase_override"] = doc.get("phase_override")
                            self._state["estop"] = bool(doc.get("estop", False))
                            self._state["seq"] = int(doc.get("seq") or 0)
            except Exception:
                pass
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass
            self._stop.wait(self._interval)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return dict(self._state)

    def close(self) -> None:
        self._stop.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=0.5)


def _render_pil_triple(
    progress: float,
    *,
    pattern: str,
    delta: dict[str, Any],
    grip_mm: float,
    tilt_deg: float,
    err_mm: float,
    fault_active: bool,
) -> dict[str, bytes]:
    """使用 Pillow 渲染 3 路实验室视角模拟画面（head / left_wrist / right_wrist）。"""
    assert Image is not None and ImageDraw is not None
    w, h = 480, 300
    dx_px = int(_clamp(delta.get("dx_mm", 0.0), -40.0, 40.0) * 1.4)
    dy_px = int(_clamp(delta.get("dy_mm", 0.0), -40.0, 40.0) * 1.6)
    dz_px = int(_clamp(delta.get("dz_mm", 0.0), -30.0, 30.0) * 1.5)

    t_rad = progress * math.tau * 2.0
    if pattern == "circle":
        orb_x = int(math.cos(t_rad) * 28)
        orb_y = int(math.sin(t_rad) * 28)
    elif pattern == "pick_place":
        orb_x = int(math.sin(progress * math.pi) * 65 - 32)
        orb_y = int(math.sin(progress * math.tau) * 18)
    else:  # figure8
        orb_x = int(math.sin(t_rad) * 38)
        orb_y = int(math.sin(t_rad * 2.0) * 22)

    frames: dict[str, bytes] = {}

    # 1. head: 全局桌面俯视 + 双臂工作区 + 目标轨迹
    im_head = Image.new("RGB", (w, h), (12, 19, 32))
    dr = ImageDraw.Draw(im_head)
    for gx in range(0, w, 40):
        dr.line([(gx, 0), (gx, h)], fill=(22, 34, 54), width=1)
    for gy in range(0, h, 40):
        dr.line([(0, gy), (w, gy)], fill=(22, 34, 54), width=1)
    # 桌面工作区边界
    dr.rectangle([48, 36, w - 48, h - 32], outline=(34, 211, 238), width=2)
    # 目标工件（左侧）
    cx, cy = 225, 162
    dr.ellipse([cx - 38, cy - 38, cx + 38, cy + 38], fill=(20, 62, 58), outline=(16, 185, 129), width=3)
    dr.ellipse([cx - 12, cy - 12, cx + 12, cy + 12], outline=(110, 231, 183), width=1)
    # 右臂执行器（随 progress + control_delta 动态移动）
    ex = int(_clamp(cx + orb_x - dy_px, 64, w - 64))
    ey = int(_clamp(cy + orb_y - dx_px, 50, h - 46))
    arm_color = (244, 63, 94) if fault_active else (56, 189, 248)
    dr.line([(w - 30, h - 18), (ex + 32, ey + 28), (ex, ey)], fill=arm_color, width=6)
    dr.ellipse([ex - 11, ey - 11, ex + 11, ey + 11], fill=arm_color, outline=(226, 232, 240), width=2)
    dr.line([(cx, cy), (ex, ey)], fill=(250, 204, 21), width=2)
    dr.text((14, 10), f"HEAD CAM | MODE={pattern.upper()} | ERR={err_mm:.1f}mm", fill=(148, 163, 184))
    if fault_active:
        dr.rectangle([10, h - 34, w - 10, h - 8], fill=(127, 29, 29), outline=(248, 113, 113), width=2)
        dr.text((20, h - 27), "FAULT DRILL: GRIPPER RELEASE JAM (31.8mm < 48.0mm GATE)", fill=(254, 226, 226))
    buf = BytesIO()
    im_head.save(buf, format="JPEG", quality=82)
    frames["head"] = buf.getvalue()

    # 2. left_wrist: 左腕目标容器 / 姿态水平仪特写
    im_l = Image.new("RGB", (w, h), (15, 23, 38))
    dr_l = ImageDraw.Draw(im_l)
    for gx in range(0, w, 48):
        dr_l.line([(gx, 0), (gx, h)], fill=(24, 38, 60), width=1)
    lcx, lcy = w // 2, h // 2 + 10
    dr_l.ellipse([lcx - 76, lcy - 76, lcx + 76, lcy + 76], fill=(17, 52, 56), outline=(45, 212, 191), width=3)
    # 轨迹粒子指示
    px = int(lcx + orb_x * 0.9 - dy_px * 0.7)
    py = int(lcy + orb_y * 0.9 - dx_px * 0.7)
    dr_l.ellipse([px - 14, py - 14, px + 14, py + 14], fill=(224, 242, 254), outline=(56, 189, 248), width=2)
    dr_l.line([(lcx - 18, lcy), (lcx + 18, lcy)], fill=(148, 163, 184), width=1)
    dr_l.line([(lcx, lcy - 18), (lcx, lcy + 18)], fill=(148, 163, 184), width=1)
    dr_l.text((14, 10), f"LEFT WRIST | TARGET ALIGNMENT | dX={delta.get('dx_mm', 0):+.1f} dY={delta.get('dy_mm', 0):+.1f}", fill=(148, 163, 184))
    buf_l = BytesIO()
    im_l.save(buf_l, format="JPEG", quality=82)
    frames["left_wrist"] = buf_l.getvalue()

    # 3. right_wrist: 右腕夹爪开度 + 倾角指示特写
    im_r = Image.new("RGB", (w, h), (16, 20, 34))
    dr_r = ImageDraw.Draw(im_r)
    rcx, rcy = w // 2, h // 2 - dz_px // 2
    half_gap = int(_clamp(grip_mm, 0.0, 60.0) * 1.45) + 18
    jaw_color = (248, 113, 113) if fault_active else (96, 165, 250)
    dr_r.rectangle([rcx - half_gap - 24, rcy - 54, rcx - half_gap, rcy + 54], fill=jaw_color, outline=(226, 232, 240), width=2)
    dr_r.rectangle([rcx + half_gap, rcy - 54, rcx + half_gap + 24, rcy + 54], fill=jaw_color, outline=(226, 232, 240), width=2)
    # 倾角指针
    ang = math.radians(tilt_deg)
    tx = int(rcx + math.sin(ang) * 70)
    ty = int(rcy - math.cos(ang) * 70)
    dr_r.line([(rcx, rcy), (tx, ty)], fill=(250, 204, 21), width=4)
    dr_r.ellipse([rcx - 8, rcy - 8, rcx + 8, rcy + 8], fill=(250, 204, 21))
    dr_r.text((14, 10), f"RIGHT WRIST | GRIP={grip_mm:.1f}mm | TILT={tilt_deg:+.1f}deg | dZ={delta.get('dz_mm', 0):+.1f}", fill=(148, 163, 184))
    buf_r = BytesIO()
    im_r.save(buf_r, format="JPEG", quality=82)
    frames["right_wrist"] = buf_r.getvalue()

    return frames


def _render_fallback_triple() -> dict[str, bytes]:
    raw = make_placeholder_jpeg()
    return {"head": raw, "left_wrist": raw, "right_wrist": raw}


def run_demo_sim(
    *,
    monitor_url: str = f"http://127.0.0.1:{DEFAULT_HUB_PORT}",
    ingest_token: str | None = None,
    pattern: str = "figure8",
    fps: float = 8.0,
    duration: float = 60.0,
    inject_fault: bool = False,
    dry_run: bool = False,
) -> int:
    """运行零硬件三路仿真演练并将画面、指标与告警实时推送到 Embodied Hub。"""
    fps = _clamp(fps, 1.0, 30.0)
    duration = _clamp(duration, 2.0, 600.0)
    stop_event = threading.Event()

    def _on_sig(_sig: int, _frame: Any) -> None:
        stop_event.set()

    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                signal.signal(sig, _on_sig)
            except Exception:
                pass

    client = LiveTelemetryClient(
        None if dry_run else monitor_url,
        source="demo_sim",
        ingest_token=ingest_token,
    )
    poller = ControlDeltaPoller(monitor_url, enabled=not dry_run)

    task_title = f"Zero-Hardware Manipulation Demo ({pattern})"
    client.start_session(
        task_title,
        steps=DEMO_STEPS,
        meta={"pattern": pattern, "inject_fault": bool(inject_fault), "fps": fps},
    )
    client.push_event(
        "Demo simulation started",
        level="info",
        reason=f"pattern={pattern}, fps={fps:.1f}, duration={duration:.0f}s, fault_drill={inject_fault}",
        step_id=DEMO_STEPS[0]["id"],
    )

    interval = 1.0 / fps
    t0 = time.monotonic()
    last_step_idx = -1
    fault_emitted = False

    try:
        while not stop_event.is_set():
            now = time.monotonic()
            elapsed = now - t0
            if elapsed >= duration:
                break

            progress = _clamp(elapsed / duration, 0.0, 1.0)
            delta = poller.snapshot()
            if delta.get("estop"):
                client.push_event(
                    "E-STOP received by simulator",
                    level="estop",
                    reason="control_delta.estop=true detected; actuators frozen immediately.",
                )
                break

            step_idx = min(len(DEMO_STEPS) - 1, int(progress * len(DEMO_STEPS)))
            if delta.get("phase_override") == "fast_cut":
                step_idx = len(DEMO_STEPS) - 1

            if step_idx != last_step_idx:
                for prev in range(max(0, last_step_idx), step_idx):
                    client.push_step(DEMO_STEPS[prev]["id"], "done")
                client.push_step(DEMO_STEPS[step_idx]["id"], "running", detail=f"progress={progress * 100:.0f}%")
                last_step_idx = step_idx

            fault_active = bool(inject_fault and progress >= 0.72)
            base_grip = 52.0 if progress < 0.25 else (8.0 if progress < 0.75 else (31.8 if fault_active else 52.0))
            base_tilt = 0.0 if progress < 0.45 else (-48.0 * math.sin(min(1.0, (progress - 0.45) / 0.40) * math.pi))
            tilt_deg = round(base_tilt + float(delta.get("delta_deg", 0.0)), 1)
            err_mm = round(
                max(
                    0.4,
                    9.5 * (1.0 - progress * 0.75)
                    + abs(math.sin(progress * 10.0)) * 1.8
                    + math.hypot(float(delta.get("dx_mm", 0.0)), float(delta.get("dy_mm", 0.0))) * 0.12,
                ),
                2,
            )
            clearance_mm = round(max(12.0, 34.0 + float(delta.get("dz_mm", 0.0)) * 0.5 - (10.0 if fault_active else 0.0)), 1)

            if Image is not None:
                frames = _render_pil_triple(
                    progress,
                    pattern=pattern,
                    delta=delta,
                    grip_mm=base_grip,
                    tilt_deg=tilt_deg,
                    err_mm=err_mm,
                    fault_active=fault_active,
                )
            else:
                frames = _render_fallback_triple()

            head_overlay = {
                "boxes": [
                    make_overlay_box(0.38, 0.40, 0.56, 0.68, label="Target Zone", color="#10b981"),
                ],
                "points": [
                    make_overlay_point(0.47, 0.54, label=f"err {err_mm:.1f}mm", color="#facc15"),
                ],
                "arrows": [
                    make_overlay_arrow(0.54, 0.50, 0.47, 0.54, label="servo", color="#38bdf8"),
                ],
            }
            client.push_frame(frames["head"], channel="head", overlay=head_overlay)
            client.push_frame(frames["left_wrist"], channel="left_wrist")
            client.push_frame(frames["right_wrist"], channel="right_wrist")

            client.push_metric(
                [
                    {
                        "key": "vision_err_mm",
                        "label": "Vision Residual",
                        "value": err_mm,
                        "unit": "mm",
                        "level": "warn" if err_mm > 8.0 else "ok",
                    },
                    {
                        "key": "clearance_mm",
                        "label": "3D Clearance",
                        "value": clearance_mm,
                        "unit": "mm",
                        "level": "warn" if clearance_mm < 20.0 else "ok",
                    },
                    {
                        "key": "gripper_mm",
                        "label": "Gripper Width",
                        "value": round(base_grip, 1),
                        "unit": "mm",
                        "level": "error" if fault_active else "ok",
                    },
                    {
                        "key": "wrist_tilt_deg",
                        "label": "Wrist Tilt",
                        "value": tilt_deg,
                        "unit": "deg",
                        "level": "ok",
                    },
                    {
                        "key": "sim_fps",
                        "label": "Stream Rate",
                        "value": round(fps, 1),
                        "unit": "fps",
                        "level": "ok",
                    },
                    {
                        "key": "progress_pct",
                        "label": "Task Progress",
                        "value": round(progress * 100.0, 1),
                        "unit": "%",
                        "level": "ok",
                    },
                ]
            )

            if fault_active and not fault_emitted:
                fault_emitted = True
                client.push_step(DEMO_STEPS[-1]["id"], "error", detail="Gripper jam at 31.8mm")
                client.push_event(
                    "Safety Gate Triggered: Gripper Release Jam",
                    level="error",
                    reason="Measured gripper opening stalled at 31.8 mm (safety threshold >= 48.0 mm for 3 consecutive fresh frames).",
                    hint="Motion halted safely in HOLD-SAFE state; inspect right_wrist snapshot before resuming.",
                    step_id=DEMO_STEPS[-1]["id"],
                )
                client.push_image(
                    frames["right_wrist"],
                    tag="gripper_jam_drill",
                    caption="Simulated fault snapshot: gripper opening stalled at 31.8 mm",
                    severity="error",
                )

            sleep_s = max(0.01, interval - (time.monotonic() - now))
            stop_event.wait(sleep_s)

        if not stop_event.is_set() and not fault_active:
            for st in DEMO_STEPS:
                client.push_step(st["id"], "done")
            client.push_event(
                "Demo simulation completed",
                level="info",
                reason="All 6 stages completed with zero safety violations.",
                step_id=DEMO_STEPS[-1]["id"],
            )
    finally:
        poller.close()
        client.close(flush_timeout=5.0)
    return 0


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Embodied Hub 零硬件三视角具身仿真演练推流器")
    p.add_argument(
        "--monitor-url",
        default=f"http://127.0.0.1:{DEFAULT_HUB_PORT}",
        help=f"Embodied Hub 中控台地址（默认 http://127.0.0.1:{DEFAULT_HUB_PORT}）",
    )
    p.add_argument("--ingest-token", default=None, help="可选推流保护令牌（默认读 HUB_INGEST_TOKEN）")
    p.add_argument("--pattern", default="figure8", choices=["figure8", "circle", "pick_place", "heart"], help="轨迹演示模式")
    p.add_argument("--fps", type=float, default=8.0, help="推流帧率（默认 8）")
    p.add_argument("--duration", type=float, default=60.0, help="运行总时长秒数（默认 60）")
    p.add_argument("--inject-fault", action="store_true", help="在流程后段注入拟真抓爪卡滞告警并抓拍诊断图")
    p.add_argument("--dry-run", action="store_true", help="本地离线自检模式，不发送网络请求")
    p.add_argument("--execute", action="store_true", help="兼容真机模板参数占位（演示模式下与默认一致）")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    return run_demo_sim(
        monitor_url=args.monitor_url,
        ingest_token=args.ingest_token,
        pattern=args.pattern,
        fps=args.fps,
        duration=args.duration,
        inject_fault=bool(args.inject_fault),
        dry_run=bool(args.dry_run),
    )


if __name__ == "__main__":
    raise SystemExit(main())
