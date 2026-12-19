"""Embodied Hub — 开源具身智能远程指挥舱、遥测 SDK 与策略旁路监控套件。

提供全平台共享的数据契约（protocol）、防阻塞推流客户端（telemetry）、
透明 WebSocket 策略旁路嗅探器（tap）与中控台后端组件，
仅依赖 Python 标准库，兼容 Python 3.10 ~ 3.14（Windows / Linux / macOS）。
"""

from __future__ import annotations

from embodied_hub.protocol import (
    API_BLACKBOX_SESSION,
    API_BLACKBOX_SESSIONS,
    API_BRAIN_COMMAND,
    API_BRAIN_START,
    API_BRAIN_STATUS,
    API_BRAIN_STOP,
    API_CONTROL_ESTOP,
    API_CONTROL_RUN,
    API_CONTROL_STOP,
    API_CONTROL_UNLOCK,
    API_HEALTH,
    API_LEGACY_ARENA_FRAME,
    API_LEGACY_ARENA_RUNS,
    API_LEGACY_LOG_FILES,
    API_LEGACY_LOG_PARSE,
    API_LIVE_EVENT,
    API_LIVE_EVENTS_SSE,
    API_LIVE_FRAME,
    API_LIVE_FRAME_JPG,
    API_LIVE_SESSION,
    API_LIVE_SNAPSHOT,
    API_LIVE_STATE,
    API_LIVE_STREAM_MJPG,
    API_SKILLS,
    DEFAULT_HUB_PORT,
    DEFAULT_POLICY_UPSTREAM_PORT,
    DEFAULT_TAP_PORT,
    DEFAULT_WLA_UPSTREAM_PORT,
    HEADER_INGEST_TOKEN,
    HEADER_OPERATOR_TOKEN,
    HEADER_OVERLAY_JSON,
    HUB_VERSION,
    ProtocolValidationError,
)

from embodied_hub.telemetry import LiveTelemetryClient

__version__ = HUB_VERSION

__all__ = [
    "__version__",
    "HUB_VERSION",
    "LiveTelemetryClient",
    "DEFAULT_HUB_PORT",
    "DEFAULT_POLICY_UPSTREAM_PORT",
    "DEFAULT_TAP_PORT",
    "DEFAULT_WLA_UPSTREAM_PORT",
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
    "API_LEGACY_ARENA_RUNS",
    "API_LEGACY_ARENA_FRAME",
    "API_LEGACY_LOG_FILES",
    "API_LEGACY_LOG_PARSE",
    "ProtocolValidationError",
]
