"""Embodied Hub 通用机器人运行日志解析器（纯标准库）。

用于「日志体检」视图开箱即用解析任意机器人控制、仿真或 VLA 运行日志：
- 提取阶段切换与耗时（如 `[Stage 1]`、`[STEP]`、`elapsed=...s`）
- 提取视觉/定位残差与修正记录（如 `err=3.2mm`、`dx=+2.0mm`）
- 提取告警、报错、急停（`WARN` / `ERROR` / `E-STOP` / `HOLD-SAFE`）事件
- 给出结构化摘要指标与诊断建议，不绑定特定机器人型号。
"""
from __future__ import annotations

import re
from typing import Any

_STAGE_RE = re.compile(
    r"(?:\[(?P<tag>(?:stage|step|phase)[^\]\r\n]{0,32})\]|===\s*(?P<hdr>[^=\r\n]{2,48})\s*===)",
    re.IGNORECASE,
)
_ERR_MM_RE = re.compile(
    r"(?:err(?:or)?|residual|偏差|残差)\s*[:=≈]\s*([+-]?\d+(?:\.\d+)?)\s*mm",
    re.IGNORECASE,
)
_DURATION_RE = re.compile(
    r"(?:elapsed|duration|耗时|took)\s*[:=]\s*(\d+(?:\.\d+)?)\s*(ms|s)\b",
    re.IGNORECASE,
)
_WARN_RE = re.compile(r"\b(WARN(?:ING)?|TIMEOUT|RETRY)\b|告警|超时|降级", re.IGNORECASE)
_ERROR_RE = re.compile(r"\b(ERROR|CRITICAL|FATAL|TRACEBACK|EXCEPTION)\b|报错|失败|异常", re.IGNORECASE)
_ESTOP_RE = re.compile(r"\b(E-?STOP|HOLD-SAFE|TRIP)\b|急停|熔断", re.IGNORECASE)
_EXIT_RE = re.compile(r"exit(?:_code|\s*code)?\s*[:=]\s*(-?\d+)", re.IGNORECASE)


def parse_robot_log(text: str) -> dict[str, Any]:
    """解析通用机器人控制/仿真日志文本，返回结构化诊断结果。"""
    raw = str(text or "")
    lines = raw.splitlines()

    stages: list[dict[str, Any]] = []
    seen_stages: set[str] = set()
    warnings: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    estops: list[dict[str, Any]] = []
    residuals_mm: list[float] = []
    durations_s: list[float] = []
    exit_code: int | None = None

    for idx, line in enumerate(lines, start=1):
        stripped = line.strip()
        if not stripped:
            continue

        m_stage = _STAGE_RE.search(stripped)
        if m_stage:
            name = (m_stage.group("tag") or m_stage.group("hdr") or "").strip()
            if name and name not in seen_stages:
                seen_stages.add(name)
                stages.append({"line": idx, "stage": name, "excerpt": stripped[:180]})

        for m_err in _ERR_MM_RE.finditer(stripped):
            try:
                residuals_mm.append(float(m_err.group(1)))
            except ValueError:
                pass

        for m_dur in _DURATION_RE.finditer(stripped):
            try:
                val = float(m_dur.group(1))
                unit = m_dur.group(2).lower()
                durations_s.append(val / 1000.0 if unit == "ms" else val)
            except ValueError:
                pass

        m_exit = _EXIT_RE.search(stripped)
        if m_exit:
            try:
                exit_code = int(m_exit.group(1))
            except ValueError:
                pass

        if _ESTOP_RE.search(stripped):
            estops.append({"line": idx, "text": stripped[:220]})
        elif _ERROR_RE.search(stripped):
            errors.append({"line": idx, "text": stripped[:220]})
        elif _WARN_RE.search(stripped):
            warnings.append({"line": idx, "text": stripped[:220]})

    verdict = "PASS"
    if estops:
        verdict = "ESTOP"
    elif errors or (exit_code is not None and exit_code != 0):
        verdict = "FAIL"
    elif warnings:
        verdict = "WARN"

    summary: dict[str, Any] = {
        "verdict": verdict,
        "line_count": len(lines),
        "stage_count": len(stages),
        "warning_count": len(warnings),
        "error_count": len(errors),
        "estop_count": len(estops),
        "exit_code": exit_code,
        "max_residual_mm": round(max((abs(v) for v in residuals_mm), default=0.0), 3) if residuals_mm else None,
        "last_residual_mm": round(residuals_mm[-1], 3) if residuals_mm else None,
        "total_duration_s": round(sum(durations_s), 3) if durations_s else None,
    }

    return {
        "parser": "embodied_hub.log_parser",
        "verdict": verdict,
        "summary": summary,
        "stages": stages[:60],
        "warnings": warnings[:50],
        "errors": errors[:50],
        "estops": estops[:30],
    }


__all__ = ["parse_robot_log"]
