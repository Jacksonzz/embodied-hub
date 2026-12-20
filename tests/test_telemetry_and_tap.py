#!/usr/bin/env python3
"""Embodied Hub 协议、防阻塞推流 SDK 与透明 WebSocket 策略旁路分发器完整单元测试。

运行方式：
    pytest tests/test_telemetry_and_tap.py -v
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import http.server
import json
import os
import secrets
import socket
import struct
import sys
import threading
import time
import unittest
import urllib.parse
from typing import Any

_TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
_REPO_ROOT = os.path.dirname(_TESTS_DIR)
_SRC_ROOT = os.path.join(_REPO_ROOT, "src")
for _p in (_SRC_ROOT, _REPO_ROOT):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import numpy as np  # noqa: E402

import embodied_hub  # noqa: E402
from embodied_hub import protocol as proto  # noqa: E402
from embodied_hub.telemetry import LiveTelemetryClient, encode_jpeg  # noqa: E402
from embodied_hub.tap import (  # noqa: E402
    MsgpackDecodeError,
    MsgpackExt,
    PureNdarray,
    WlaMonitorTap,
    extract_wla_telemetry,
    pure_msgpack_pack,
    pure_msgpack_unpack,
)


# ---------------------------------------------------------------------------
# 测试辅助设施：空闲端口分配、Mock Hub HTTP 服务、纯 stdlib RFC 6455 帧工具
# ---------------------------------------------------------------------------

_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _ws_build_frame(
    opcode: int,
    payload: bytes,
    *,
    fin: bool = True,
    masked: bool = False,
) -> bytes:
    b0 = (0x80 if fin else 0x00) | (opcode & 0x0F)
    n = len(payload)
    mask_bit = 0x80 if masked else 0x00
    if n < 126:
        header = bytes([b0, mask_bit | n])
    elif n <= 0xFFFF:
        header = struct.pack("!BBH", b0, mask_bit | 126, n)
    else:
        header = struct.pack("!BBQ", b0, mask_bit | 127, n)

    if masked:
        mask = secrets.token_bytes(4)
        if n:
            full_mask = (mask * ((n // 4) + 1))[:n]
            masked_payload = (
                int.from_bytes(payload, "little") ^ int.from_bytes(full_mask, "little")
            ).to_bytes(n, "little")
        else:
            masked_payload = b""
        return header + mask + masked_payload
    return header + payload


async def _ws_read_message(reader: asyncio.StreamReader) -> tuple[int, bytes]:
    """读取一条完整的 RFC 6455 消息（自动跳过 Ping/Pong 并拼接分片）。"""
    frag_op: int | None = None
    frag_buf = bytearray()
    while True:
        hdr = await reader.readexactly(2)
        b0, b1 = hdr[0], hdr[1]
        fin = (b0 >> 7) & 1
        opcode = b0 & 0x0F
        masked = (b1 >> 7) & 1
        length = b1 & 0x7F
        if length == 126:
            length = struct.unpack("!H", await reader.readexactly(2))[0]
        elif length == 127:
            length = struct.unpack("!Q", await reader.readexactly(8))[0]
        mask_key = await reader.readexactly(4) if masked else b""
        payload = await reader.readexactly(length) if length else b""
        if masked and payload:
            full_mask = (mask_key * ((len(payload) // 4) + 1))[: len(payload)]
            payload = (
                int.from_bytes(payload, "little") ^ int.from_bytes(full_mask, "little")
            ).to_bytes(len(payload), "little")
        if opcode in (9, 10):
            continue
        if opcode == 8:
            return 8, payload
        if opcode in (1, 2):
            frag_op = opcode
            frag_buf = bytearray(payload)
        elif opcode == 0:
            frag_buf.extend(payload)
        if fin and frag_op is not None:
            return frag_op, bytes(frag_buf)


class _MockHubServer:
    """线程安全的本地 Mock Hub HTTP 服务器，记录全部收到的会话、帧与事件。"""

    def __init__(self, *, delay_s: float = 0.0, expected_token: str = "") -> None:
        self.delay_s = delay_s
        self.expected_token = expected_token
        self.force_status: int | None = None
        self.lock = threading.Lock()
        self.sessions: list[dict[str, Any]] = []
        self.frames: list[dict[str, Any]] = []
        self.events: list[dict[str, Any]] = []
        self.auth_failures = 0

        parent = self

        class _Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt: str, *args: Any) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length) if length > 0 else b""
                if parent.delay_s > 0:
                    time.sleep(parent.delay_s)

                forced = parent.force_status
                if forced is not None:
                    resp = b'{"error":"injected_fault"}'
                    self.send_response(int(forced))
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(resp)))
                    self.end_headers()
                    self.wfile.write(resp)
                    return

                if parent.expected_token:
                    got = self.headers.get(proto.HEADER_INGEST_TOKEN, "")
                    if got != parent.expected_token:
                        with parent.lock:
                            parent.auth_failures += 1
                        resp = b'{"error":"forbidden"}'
                        self.send_response(403)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(resp)))
                        self.end_headers()
                        self.wfile.write(resp)
                        return

                parsed = urllib.parse.urlparse(self.path)
                qs = urllib.parse.parse_qs(parsed.query)

                if parsed.path == proto.API_LIVE_SESSION:
                    data = json.loads(body.decode("utf-8"))
                    with parent.lock:
                        parent.sessions.append(data)
                elif parsed.path == proto.API_LIVE_FRAME:
                    ch = (qs.get("channel") or ["head"])[0]
                    sid = (qs.get("session_id") or [""])[0]
                    fps = (qs.get("fps") or [""])[0]
                    ov_hdr = self.headers.get(proto.HEADER_OVERLAY_JSON, "")
                    with parent.lock:
                        parent.frames.append(
                            {
                                "channel": ch,
                                "session_id": sid,
                                "fps": fps,
                                "bytes": body,
                                "overlay_header": ov_hdr,
                            }
                        )
                elif parsed.path == proto.API_LIVE_EVENT:
                    data = json.loads(body.decode("utf-8"))
                    with parent.lock:
                        parent.events.append(data)

                resp = b'{"ok":true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(resp)))
                self.end_headers()
                self.wfile.write(resp)

        self._httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.port = int(self._httpd.server_address[1])
        self.url = f"http://127.0.0.1:{self.port}"
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        self._thread.join(timeout=1.0)


# ---------------------------------------------------------------------------
# 1. 通用协议契约测试
# ---------------------------------------------------------------------------


class TestProtocol(unittest.TestCase):
    def test_package_exports(self) -> None:
        self.assertEqual(embodied_hub.__version__, proto.HUB_VERSION)
        self.assertEqual(proto.DEFAULT_HUB_PORT, 8788)
        self.assertEqual(proto.DEFAULT_TAP_PORT, 8601)
        self.assertEqual(proto.DEFAULT_WLA_UPSTREAM_PORT, 8600)

    def test_safe_id_and_sanitize(self) -> None:
        self.assertTrue(proto.is_safe_id("sess_20261218_ab12"))
        self.assertFalse(proto.is_safe_id("../secret"))
        self.assertFalse(proto.is_safe_id("a/b"))
        self.assertFalse(proto.is_safe_id("a\\b"))
        self.assertFalse(proto.is_safe_id(""))
        self.assertEqual(proto.sanitize_id("../bad/path!!"), "bad_path")
        self.assertEqual(proto.sanitize_channel("cam_left_wrist"), "cam_left_wrist")

    def test_normalize_session_and_events(self) -> None:
        sess = proto.normalize_session_payload(
            {
                "task_name": "拉花演练",
                "source": "unit_test",
                "steps": [{"id": "s1", "label": "摆杯"}, {"id": "s2", "label": "倾倒", "status": "done"}],
            }
        )
        self.assertTrue(proto.is_safe_id(sess["session_id"]))
        self.assertEqual(len(sess["steps"]), 2)
        self.assertEqual(sess["steps"][0]["status"], "pending")
        self.assertEqual(sess["steps"][1]["status"], "done")

        # 5 种事件原语均校验通过
        m = proto.normalize_live_event_envelope(
            {
                "kind": "metric",
                "payload": {"items": [{"key": "grip", "label": "右爪", "value": float("nan"), "unit": "mm"}]},
            }
        )
        self.assertIsNone(m["payload"]["items"][0]["value"])
        self.assertNotIn("NaN", proto.json_dumps(m))

        st = proto.normalize_live_event_envelope(
            {"kind": "step", "payload": {"step_id": "s1", "status": "running", "detail": "进行中"}}
        )
        self.assertEqual(st["payload"]["step_id"], "s1")

        ev = proto.normalize_live_event_envelope(
            {"kind": "event", "payload": {"level": "warn", "title": "超时", "hint": "检查手爪"}}
        )
        self.assertEqual(ev["payload"]["level"], "warn")

        img = proto.normalize_live_event_envelope(
            {
                "kind": "image",
                "payload": {
                    "tag": "diag",
                    "caption": "抓拍",
                    "mime": "image/jpeg",
                    "data_b64": base64.b64encode(b"\xff\xd8\xff\xd9").decode("ascii"),
                },
            }
        )
        self.assertEqual(img["payload"]["mime"], "image/jpeg")

        ov = proto.normalize_live_event_envelope(
            {
                "kind": "overlay",
                "payload": {
                    "channel": "head",
                    "boxes": [{"x": -0.2, "y": 1.5, "w": 0.3, "h": 0.4, "label": "杯口"}],
                    "points": [{"x": 0.5, "y": 0.5, "label": "中心"}],
                    "arrows": [{"x1": 0.1, "y1": 0.2, "x2": 0.4, "y2": 0.5, "label": "+3mm"}],
                    "hud_note": "已锁定",
                },
            }
        )
        self.assertEqual(ov["payload"]["boxes"][0]["x"], 0.0)
        self.assertEqual(ov["payload"]["boxes"][0]["y"], 1.0)

        with self.assertRaises(proto.ProtocolValidationError):
            proto.normalize_live_event_envelope({"kind": "invalid_kind", "payload": {}})

    def test_overlay_header_and_streaming_formats(self) -> None:
        ov = {"channel": "head", "boxes": [{"x": 0.1, "y": 0.2, "w": 0.3, "h": 0.4, "label": "目标"}]}
        b64_hdr = proto.encode_overlay_header(ov, mode="base64")
        url_hdr = proto.encode_overlay_header(ov, mode="url")
        self.assertEqual(proto.decode_overlay_header(b64_hdr)["boxes"][0]["label"], "目标")
        self.assertEqual(proto.decode_overlay_header(url_hdr)["boxes"][0]["label"], "目标")

        sse = proto.format_sse_event("state_patch", {"k": "值"}, event_id="42")
        self.assertIn(b"id: 42\n", sse)
        self.assertIn(b"event: state_patch\n", sse)
        self.assertTrue(sse.endswith(b"\n\n"))
        self.assertEqual(proto.format_sse_comment("ping"), b": ping\n\n")

        part = proto.format_mjpeg_part(b"\xff\xd8\xff\xd9")
        self.assertIn(b"--frame\r\nContent-Type: image/jpeg\r\nContent-Length: 4\r\n\r\n\xff\xd8\xff\xd9\r\n", part)


# ---------------------------------------------------------------------------
# 2. 防阻塞推流 SDK 测试
# ---------------------------------------------------------------------------


class TestLiveTelemetrySDK(unittest.TestCase):
    def test_encode_jpeg_cv2_and_pil_fallback(self) -> None:
        img = np.zeros((120, 160, 3), dtype=np.uint8)
        img[20:80, 30:110, 2] = 220

        try:
            import cv2 as _cv2_check  # type: ignore[import-not-found]
            has_cv2 = _cv2_check is not None
        except Exception:
            has_cv2 = False

        jpg_cv2 = encode_jpeg(img, quality=80, max_width=80, is_bgr=True, backend="cv2")
        if has_cv2:
            self.assertIsNotNone(jpg_cv2)
            assert jpg_cv2 is not None
            self.assertTrue(jpg_cv2.startswith(b"\xff\xd8") and jpg_cv2.endswith(b"\xff\xd9"))
        else:
            self.assertIsNone(jpg_cv2)

        jpg_auto = encode_jpeg(img, quality=80, max_width=80, is_bgr=True, backend="auto")
        self.assertIsNotNone(jpg_auto)
        assert jpg_auto is not None
        self.assertTrue(jpg_auto.startswith(b"\xff\xd8") and jpg_auto.endswith(b"\xff\xd9"))

        jpg_pil = encode_jpeg(img, quality=80, max_width=80, is_bgr=True, backend="pil")
        self.assertIsNotNone(jpg_pil)
        assert jpg_pil is not None
        self.assertTrue(jpg_pil.startswith(b"\xff\xd8") and jpg_pil.endswith(b"\xff\xd9"))

        raw = b"\xff\xd8test\xff\xd9"
        self.assertEqual(encode_jpeg(raw), raw)

    def test_disconnected_nonblocking_latency_and_circuit_breaker(self) -> None:
        """断网/拒连下：主线程 push_frame 100 次均值 < 2ms（目标 < 0.5ms），永不抛异常并触发熔断。"""
        closed_port = _find_free_port()
        client = LiveTelemetryClient(
            f"http://127.0.0.1:{closed_port}",
            source="offline_bench",
            timeout=0.15,
            failure_threshold=2,
            backoff_base=1.0,
            backoff_max=4.0,
        )
        try:
            frame = np.random.randint(0, 255, size=(480, 640, 3), dtype=np.uint8)

            per_call_ms: list[float] = []
            t0 = time.perf_counter()
            for i in range(100):
                tc0 = time.perf_counter()
                client.push_frame(frame, channel="head", fps=30.0)
                per_call_ms.append((time.perf_counter() - tc0) * 1000.0)
                if i % 10 == 0:
                    client.push_event(f"事件-{i}", level="info")
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            avg_ms = elapsed_ms / 100.0
            per_call_ms.sort()
            p50_ms = per_call_ms[len(per_call_ms) // 2]
            self.assertLess(avg_ms, 2.0, f"断网下 push_frame 均值过高: {avg_ms:.3f} ms")
            self.assertLess(p50_ms, 0.5, f"断网下 push_frame 中位耗时未达 <0.5ms 目标: {p50_ms:.3f} ms")

            # 等待后台线程尝试并触发熔断
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                st = client.stats()
                if st["circuit_open"]:
                    break
                time.sleep(0.05)
                client.push_frame(frame, channel="head")

            st = client.stats()
            self.assertTrue(st["circuit_open"], f"连续拒连后应触发指数退避熔断，当前状态: {st}")
            self.assertGreaterEqual(st["consecutive_failures"], 2)
            self.assertGreater(st["frames_dropped"], 0)
        finally:
            client.close(flush_timeout=0.0)

    def test_high_concurrency_overwrite_drop_frames(self) -> None:
        """高并发推流至慢速服务端：容量=1 覆盖式信箱应积极丢弃旧帧，且最终送达最新帧。"""
        hub = _MockHubServer(delay_s=0.05)
        client = LiveTelemetryClient(hub.url, source="burst_test", timeout=0.25)
        try:
            # 用 4 字节标记 + 最小 JPEG 头尾，便于识别送达的是哪一帧序号
            total_frames = 120
            barrier = threading.Barrier(4)
            errors: list[Exception] = []

            def _worker(tid: int) -> None:
                try:
                    barrier.wait(timeout=2.0)
                    for idx in range(total_frames // 4):
                        seq = tid * 1000 + idx
                        payload = b"\xff\xd8" + f"SEQ={seq:05d}".encode("ascii") + b"\xff\xd9"
                        client.push_frame(payload, channel="head")
                except Exception as exc:
                    errors.append(exc)

            threads = [threading.Thread(target=_worker, args=(t,)) for t in range(4)]
            t0 = time.perf_counter()
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=3.0)
            push_elapsed_ms = (time.perf_counter() - t0) * 1000.0

            self.assertEqual(errors, [])
            self.assertLess(push_elapsed_ms, 500.0)

            # 最后推一帧明确的哨兵帧，验证容量=1 信箱保证送达最新帧
            sentinel = b"\xff\xd8FINAL_LATEST_FRAME\xff\xd9"
            client.push_frame(sentinel, channel="head")
            client.flush(timeout=1.5)

            st = client.stats()
            self.assertEqual(st["frames_pushed"], total_frames + 1)
            self.assertGreater(st["frames_dropped"], 50, f"并发压测下应大量覆盖丢弃旧帧，状态: {st}")
            self.assertLess(st["frames_sent"], total_frames)
            with hub.lock:
                self.assertGreaterEqual(len(hub.frames), 1)
                self.assertEqual(hub.frames[-1]["bytes"], sentinel)
        finally:
            client.close(flush_timeout=0.1)
            hub.close()

    def test_end_to_end_all_primitives_and_auth_and_recovery(self) -> None:
        """全信号原语端到端推送、鉴权头透传、异常输入不崩溃与熔断恢复验证。"""
        hub = _MockHubServer(expected_token="test-ingest-token-123")
        client = LiveTelemetryClient(
            hub.url,
            source="e2e_test",
            ingest_token="test-ingest-token-123",
            timeout=0.25,
        )
        try:
            sid = client.start_session(
                "拉花全链路单测",
                steps=[{"id": "s1", "label": "识别"}, {"id": "s2", "label": "倒奶"}],
                meta={"robot": "g1"},
            )
            self.assertIsNotNone(sid)

            img = np.full((64, 64, 3), 120, dtype=np.uint8)
            client.push_frame(
                img,
                channel="head",
                fps=15.0,
                overlay={"channel": "head", "boxes": [{"x": 0.2, "y": 0.2, "w": 0.5, "h": 0.5, "label": "杯"}]},
            )
            client.push_metric([{"key": "right_grip", "label": "右爪开度", "value": 31.8, "unit": "mm", "level": "warn"}])
            client.push_step("s1", "done", detail="杯口中心已锁定")
            client.push_event("松爪超时告警", level="warn", reason="卡在 31.8mm", hint="检查力矩阈值", step_id="s2")
            client.push_image(img, tag="fault_snap", caption="告警抓拍", severity="warn")
            client.push_overlay("head", points=[{"x": 0.5, "y": 0.5, "label": "目标点"}], hud_note="微调 +2mm")

            # 非法输入绝对不抛异常
            client.push_frame(None)
            client.push_frame(object())
            client.push_image(object())

            self.assertTrue(client.flush(timeout=2.0))
            st = client.stats()
            self.assertEqual(st["http_errors"], 0)
            self.assertEqual(hub.auth_failures, 0)

            with hub.lock:
                self.assertEqual(len(hub.sessions), 1)
                self.assertEqual(hub.sessions[0]["session_id"], sid)
                self.assertEqual(len(hub.frames), 1)
                self.assertTrue(hub.frames[0]["bytes"].startswith(b"\xff\xd8"))
                decoded_ov = proto.decode_overlay_header(hub.frames[0]["overlay_header"])
                self.assertEqual(decoded_ov["boxes"][0]["label"], "杯")

                kinds = {e["kind"] for e in hub.events}
                self.assertEqual(kinds, {"metric", "step", "event", "image", "overlay"})
                for env in hub.events:
                    proto.normalize_live_event_envelope(env)
        finally:
            client.close(flush_timeout=0.1)
            hub.close()

    def test_circuit_breaker_half_open_recovery(self) -> None:
        """服务端故障触发熔断后，服务恢复时半开探测应自动恢复推送（零竞态轮询校验）。"""
        hub = _MockHubServer()
        client = LiveTelemetryClient(
            hub.url,
            source="recovery",
            timeout=0.15,
            failure_threshold=2,
            backoff_base=0.12,
            backoff_max=0.3,
        )
        try:
            # 1. 先确认正常连通
            client.push_event("初始连通")
            self.assertTrue(client.flush(timeout=1.5))
            self.assertEqual(client.stats()["events_sent"], 1)

            # 2. 注入服务端 503 故障，轮询等待连续失败 >= 2 且熔断器开启
            hub.force_status = 503
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                st = client.stats()
                if st["consecutive_failures"] >= 2 and st["circuit_open"]:
                    break
                client.push_event("服务端异常期间")
                time.sleep(0.03)
            st = client.stats()
            self.assertGreaterEqual(st["consecutive_failures"], 2, f"应累计至少2次失败，状态: {st}")
            self.assertTrue(st["circuit_open"], f"连续失败后应打开熔断器，状态: {st}")

            # 3. 恢复服务端，轮询等待退避结束并完成半开探测恢复
            hub.force_status = None
            recover_deadline = time.monotonic() + 3.0
            while time.monotonic() < recover_deadline:
                st = client.stats()
                if not st["circuit_open"]:
                    client.push_event("恢复后首包")
                    if client.flush(timeout=1.0):
                        st = client.stats()
                        if st["consecutive_failures"] == 0 and st["events_sent"] >= 2:
                            break
                time.sleep(0.04)

            st = client.stats()
            self.assertFalse(st["circuit_open"], f"服务端恢复后熔断器应关闭，状态: {st}")
            self.assertEqual(st["consecutive_failures"], 0, f"恢复后失败计数应归零，状态: {st}")
            self.assertGreaterEqual(st["events_sent"], 2, f"恢复后应成功发送新事件，状态: {st}")
        finally:
            client.close(flush_timeout=0.1)
            hub.close()


# ---------------------------------------------------------------------------
# 3. 纯 Python Msgpack 解包器测试
# ---------------------------------------------------------------------------


class TestPureMsgpackUnpacker(unittest.TestCase):
    def test_all_primitive_and_numpy_types(self) -> None:
        img = np.arange(256 * 256 * 3, dtype=np.uint32).reshape(256, 256, 3) % 256
        img_u8 = img.astype(np.uint8)
        ee_f32 = np.array([0.31, -0.18, 0.05, 1.0, 0.0, 0.0, 0.0, 1.0, 0.0], dtype=np.float32)
        act_f64 = np.linspace(-1.5, 2.5, 18, dtype=np.float64).reshape(3, 6)
        mask_bool = np.array([True, False, True, True], dtype=np.bool_)
        ints_i32 = np.array([-100000, 0, 42, 2147483647], dtype=np.int32)

        sample = {
            "none_v": None,
            "bool_t": True,
            "bool_f": False,
            "int_pos_fix": 7,
            "int_neg_fix": -19,
            "int_u8": 200,
            "int_u16": 50000,
            "int_u32": 3_000_000_000,
            "int_u64": (1 << 62) + 77,
            "int_i8": -100,
            "int_i16": -25000,
            "int_i32": -1_500_000_000,
            "int_i64": -(1 << 50),
            "float_val": 3.1415926535,
            "str_short": "hello",
            "str_cn": "G1 机器人双臂拉花实时遥测" * 20,
            "bytes_small": b"\x00\x01\x02\xff",
            "bytes_large": b"A" * 70000,
            "list_val": [1, "two", False, None, [3.5, -4]],
            "list_long": list(range(25)),
            "nested_dict": {f"k{i}": i for i in range(20)},
            "img": img_u8,
            "ee": ee_f32,
            "act": act_f64,
            "mask": mask_bool,
            "ints": ints_i32,
            "scalar_f32": np.float32(1.25),
        }

        packed = pure_msgpack_pack(sample)
        unpacked = pure_msgpack_unpack(packed, decode_numpy=True, use_numpy=True)

        self.assertIsNone(unpacked["none_v"])
        self.assertIs(unpacked["bool_t"], True)
        self.assertIs(unpacked["bool_f"], False)
        for k in (
            "int_pos_fix",
            "int_neg_fix",
            "int_u8",
            "int_u16",
            "int_u32",
            "int_u64",
            "int_i8",
            "int_i16",
            "int_i32",
            "int_i64",
            "str_short",
            "str_cn",
            "bytes_small",
            "bytes_large",
            "list_val",
            "list_long",
            "nested_dict",
        ):
            self.assertEqual(unpacked[k], sample[k], f"字段不一致: {k}")
        self.assertAlmostEqual(unpacked["float_val"], sample["float_val"], places=9)
        self.assertTrue(np.array_equal(unpacked["img"], img_u8))
        self.assertTrue(np.allclose(unpacked["ee"], ee_f32))
        self.assertTrue(np.allclose(unpacked["act"], act_f64))
        self.assertTrue(np.array_equal(unpacked["mask"], mask_bool))
        self.assertTrue(np.array_equal(unpacked["ints"], ints_i32))
        self.assertAlmostEqual(float(unpacked["scalar_f32"]), 1.25, places=6)

        # 纯 Python 无 numpy 模式也应精确还原 PureNdarray
        pure_only = pure_msgpack_unpack(packed, decode_numpy=True, use_numpy=False)
        self.assertIsInstance(pure_only["img"], PureNdarray)
        self.assertEqual(pure_only["img"].shape, (256, 256, 3))
        self.assertEqual(pure_only["img"].dtype, "|u1")
        self.assertIsInstance(pure_only["ints"], PureNdarray)
        self.assertEqual(pure_only["ints"].tolist(), [-100000, 0, 42, 2147483647])

        # 验证 float32 (0xca) 与 fixext1 (0xd4)
        f32_bytes = struct.pack(">Bf", 0xCA, 1.5)
        self.assertAlmostEqual(pure_msgpack_unpack(f32_bytes), 1.5, places=6)
        ext_bytes = struct.pack(">BbB", 0xD4, 7, 0xAB)
        self.assertEqual(pure_msgpack_unpack(ext_bytes), MsgpackExt(7, b"\xab"))

    def test_security_and_malformed_msgpack(self) -> None:
        # 拒绝危险 object dtype
        evil = pure_msgpack_pack(
            {b"__ndarray__": True, b"data": b"\x00" * 8, b"dtype": "|O", b"shape": [1]}
        )
        with self.assertRaises(MsgpackDecodeError):
            pure_msgpack_unpack(evil)

        # 拒绝 shape 与缓冲区长度不匹配
        bad_len = pure_msgpack_pack(
            {b"__ndarray__": True, b"data": b"\x00" * 4, b"dtype": "<f4", b"shape": [10]}
        )
        with self.assertRaises(MsgpackDecodeError):
            pure_msgpack_unpack(bad_len)

        # 截断输入抛出 MsgpackDecodeError
        with self.assertRaises(MsgpackDecodeError):
            pure_msgpack_unpack(b"\xda\x00\x10short")

        # 超过最大嵌套深度抛出 MsgpackDecodeError
        deep = b"\x91" * 40 + b"\x01"
        with self.assertRaises(MsgpackDecodeError):
            pure_msgpack_unpack(deep, max_depth=16)

    def test_cross_check_with_real_msgpack_numpy_and_recorded_audit(self) -> None:
        """若本机存在 msgpack_numpy 与真实审计录制包，执行字节级交叉验证。"""
        try:
            import msgpack_numpy  # type: ignore[import-not-found]
        except Exception:
            self.skipTest("环境未安装 msgpack_numpy，跳过交叉对照")

        obs_img = np.random.randint(0, 255, size=(256, 256, 3), dtype=np.uint8)
        payload = {
            "type": "get_action",
            "obs": {
                "instruction": "pick up the latte cup",
                "observation.images.cam_left_high": obs_img,
                "observation.state.left_ee_6d": np.linspace(0.1, 0.9, 9, dtype=np.float32),
                "observation.state.right_gripper": np.array([2.25], dtype=np.float32),
            },
        }
        wire = msgpack_numpy.packb(payload)
        decoded = pure_msgpack_unpack(wire)
        self.assertEqual(decoded["type"], "get_action")
        self.assertEqual(decoded["obs"]["instruction"], "pick up the latte cup")
        self.assertTrue(np.array_equal(decoded["obs"]["observation.images.cam_left_high"], obs_img))

        # 若仓库内存在真实录制 WLA request/response 文件，顺带实测解包与摘要提取
        req_file = os.path.join(
            _REPO_ROOT,
            "artifacts",
            "wla_real_audit",
            "20261113T130645Z",
            "requests",
            "block_0000.msgpack",
        )
        resp_file = os.path.join(
            _REPO_ROOT,
            "artifacts",
            "wla_real_audit",
            "20261113T130645Z",
            "responses",
            "block_0000.msgpack",
        )
        if os.path.isfile(req_file) and os.path.isfile(resp_file):
            with open(req_file, "rb") as f:
                req_dec = pure_msgpack_unpack(f.read())
            req_ext = extract_wla_telemetry(req_dec, direction="c2s")
            self.assertIn("cam_high", req_ext["images"])
            self.assertIn("cam_left_wrist", req_ext["images"])
            self.assertIn("cam_right_wrist", req_ext["images"])
            self.assertGreater(len(req_ext["metrics"]), 0)

            with open(resp_file, "rb") as f:
                resp_dec = pure_msgpack_unpack(f.read())
            resp_ext = extract_wla_telemetry(resp_dec, direction="s2c")
            self.assertGreater(len(resp_ext["metrics"]), 0)


# ---------------------------------------------------------------------------
# 4. Mock WebSocket :8601 -> 模拟上游 100% 无损双向转发与旁路抄送测试
# ---------------------------------------------------------------------------


class TestWlaMonitorTap(unittest.TestCase):
    def test_transparent_bidirectional_lossless_relay_and_hub_mirroring(self) -> None:
        """验证 Mock WS 客户端 -> :8601 旁路 -> Mock 上游：
        1. 双向字节 100% 逐字节无损转发（含 256x256x3 多相机大帧、分片帧、Ping 穿插与随机回显字节）；
        2. 旁路自动提取 cam_high/cam_left_wrist/cam_right_wrist 图像与状态/动作指标抄送给 Mock Hub；
        3. 纯 TCP 探活不惊动上游服务器。
        """
        hub = _MockHubServer()
        upstream_received: list[bytes] = []
        upstream_connections = 0

        img_high = np.zeros((256, 256, 3), dtype=np.uint8)
        img_high[:, :, 0] = 200
        img_lw = np.zeros((256, 256, 3), dtype=np.uint8)
        img_lw[:, :, 1] = 180
        img_rw = np.zeros((256, 256, 3), dtype=np.uint8)
        img_rw[:, :, 2] = 160

        metadata_wire = pure_msgpack_pack(
            {
                "model_family": "wla",
                "action_space": "ee",
                "data_keys": ["observation.images.cam_left_high", "action.left_ee_rpy"],
            }
        )
        req1_wire = pure_msgpack_pack(
            {
                "type": "get_action",
                "obs": {
                    "instruction": "grasp the espresso cup",
                    "observation.images.cam_left_high": img_high,
                    "observation.images.cam_left_wrist": img_lw,
                    "observation.images.cam_right_wrist": img_rw,
                    "observation.state.left_ee_6d": np.array([0.25, 0.12, 0.08, 1, 0, 0, 0, 1, 0], dtype=np.float32),
                    "observation.state.right_gripper": np.array([3.2], dtype=np.float32),
                    "observation.state.hand_state": np.full(12, 0.75, dtype=np.float32),
                },
            }
        )
        resp1_wire = pure_msgpack_pack(
            {
                "action.left_ee_rpy": np.linspace(0.0, 0.06, 30 * 6, dtype=np.float32).reshape(1, 30, 6),
                "action.right_gripper": np.full((1, 30, 1), 0.4, dtype=np.float32),
            }
        )
        # 第二包：任意二进制字节（非合法 msgpack），验证旁路解码失败丝毫不影响 100% 无损转发！
        req2_raw = b"\xc1RAW_BINARY_NON_MSGPACK_" + secrets.token_bytes(8192)
        resp2_raw = b"\xc1UPSTREAM_ECHO_" + hashlib.sha256(req2_raw).digest() + secrets.token_bytes(4096)

        async def _scenario() -> None:
            async def _mock_upstream(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
                nonlocal upstream_connections
                upstream_connections += 1
                try:
                    raw_hdr = await reader.readuntil(b"\r\n\r\n")
                    ws_key = ""
                    for line in raw_hdr.decode("latin1").split("\r\n"):
                        if line.lower().startswith("sec-websocket-key:"):
                            ws_key = line.split(":", 1)[1].strip()
                    accept = base64.b64encode(
                        hashlib.sha1((ws_key + _WS_GUID).encode("ascii")).digest()
                    ).decode("ascii")
                    # 模拟真实 WLA：101 响应与首帧 metadata 粘包连续发出
                    writer.write(
                        (
                            "HTTP/1.1 101 Switching Protocols\r\n"
                            "Upgrade: websocket\r\n"
                            "Connection: Upgrade\r\n"
                            f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
                        ).encode("ascii")
                        + _ws_build_frame(2, metadata_wire, fin=True, masked=False)
                    )
                    await writer.drain()

                    # 请求 1 -> 返回动作响应 1
                    op1, msg1 = await _ws_read_message(reader)
                    assert op1 == 2
                    upstream_received.append(msg1)
                    writer.write(_ws_build_frame(2, resp1_wire, fin=True, masked=False))
                    await writer.drain()

                    # 请求 2（非法 msgpack 原始二进制）-> 返回原样哈希确认包
                    op2, msg2 = await _ws_read_message(reader)
                    assert op2 == 2
                    upstream_received.append(msg2)
                    writer.write(_ws_build_frame(2, resp2_raw, fin=True, masked=False))
                    await writer.drain()

                    # 等待关闭帧
                    await asyncio.sleep(0.05)
                finally:
                    writer.close()
                    try:
                        await writer.wait_closed()
                    except Exception:
                        pass

            upstream_srv = await asyncio.start_server(_mock_upstream, "127.0.0.1", 0)
            upstream_port = int(upstream_srv.sockets[0].getsockname()[1])

            tap = WlaMonitorTap(
                listen_host="127.0.0.1",
                listen_port=0,
                upstream_url=f"ws://127.0.0.1:{upstream_port}",
                monitor_url=hub.url,
                max_fps=0.0,  # 单测不限帧率
                jpeg_quality=80,
            )
            await tap.start()
            tap_port = tap.bound_port

            try:
                # 1. 纯 TCP 探活连接后立即关闭：绝不能触发上游连接
                pr, pw = await asyncio.open_connection("127.0.0.1", tap_port)
                pw.close()
                await pw.wait_closed()
                await asyncio.sleep(0.05)
                self.assertEqual(upstream_connections, 0, "TCP 端口探活不应惊动上游 :8600")

                # 2. 真实 WebSocket 客户端经 :8601 连接上游
                cr, cw = await asyncio.open_connection("127.0.0.1", tap_port)
                ws_key = base64.b64encode(secrets.token_bytes(16)).decode("ascii")
                cw.write(
                    (
                        "GET / HTTP/1.1\r\n"
                        f"Host: 127.0.0.1:{tap_port}\r\n"
                        "Upgrade: websocket\r\n"
                        "Connection: Upgrade\r\n"
                        f"Sec-WebSocket-Key: {ws_key}\r\n"
                        "Sec-WebSocket-Version: 13\r\n"
                        "Sec-WebSocket-Extensions: permessage-deflate\r\n\r\n"
                    ).encode("ascii")
                )
                await cw.drain()

                resp_hdr = await cr.readuntil(b"\r\n\r\n")
                self.assertIn(b"101 Switching Protocols", resp_hdr)

                # 读取首帧 metadata（应与上游字节 100% 一致）
                op0, got_meta = await _ws_read_message(cr)
                self.assertEqual(op0, 2)
                self.assertEqual(got_meta, metadata_wire)

                # 将请求 1 分成两片发送，并在中间穿插一条 Ping 控制帧测试 RFC 6455 合规性
                mid = len(req1_wire) // 2
                cw.write(_ws_build_frame(2, req1_wire[:mid], fin=False, masked=True))
                cw.write(_ws_build_frame(9, b"ping", fin=True, masked=True))
                cw.write(_ws_build_frame(0, req1_wire[mid:], fin=True, masked=True))
                await cw.drain()

                op1, got_resp1 = await _ws_read_message(cr)
                self.assertEqual(op1, 2)
                self.assertEqual(got_resp1, resp1_wire)

                # 发送非 msgpack 二进制请求 2
                cw.write(_ws_build_frame(2, req2_raw, fin=True, masked=True))
                await cw.drain()

                op2, got_resp2 = await _ws_read_message(cr)
                self.assertEqual(op2, 2)
                self.assertEqual(got_resp2, resp2_raw)

                cw.write(_ws_build_frame(8, b"", fin=True, masked=True))
                await cw.drain()
                cw.close()
                await cw.wait_closed()

                # 确定性等待后台抄送线程与 LiveTelemetryClient 完成 3 路相机帧及双向响应指标投递（避免 CI 负载抖动）
                wait_deadline = time.monotonic() + 3.5
                while time.monotonic() < wait_deadline:
                    if tap.telemetry is not None:
                        tap.telemetry.flush(timeout=0.5)
                    with hub.lock:
                        chs = {f["channel"] for f in hub.frames}
                        mkeys = {
                            item["key"]
                            for ev in hub.events
                            if ev["kind"] == "metric"
                            for item in ev["payload"].get("items", [])
                        }
                    if {"cam_high", "cam_left_wrist", "cam_right_wrist"}.issubset(chs) and {
                        "obs_right_gripper",
                        "wla_rtt_ms",
                        "wla_chunk_steps",
                    }.issubset(mkeys):
                        break
                    await asyncio.sleep(0.05)
            finally:
                await tap.stop()
                upstream_srv.close()
                await upstream_srv.wait_closed()

        try:
            asyncio.run(_scenario())

            # 校验上游收到字节与客户端发送字节 100% 完全一致
            self.assertEqual(upstream_connections, 1)
            self.assertEqual(len(upstream_received), 2)
            self.assertEqual(upstream_received[0], req1_wire)
            self.assertEqual(upstream_received[1], req2_raw)

            # 校验 Mock Hub 收到会话、3 路 JPEG 相机帧以及指标/事件
            with hub.lock:
                self.assertGreaterEqual(len(hub.sessions), 1)
                frame_channels = {f["channel"] for f in hub.frames}
                self.assertTrue(
                    {"cam_high", "cam_left_wrist", "cam_right_wrist"}.issubset(frame_channels),
                    f"Mock Hub 应收到三路相机图像，实际通道: {frame_channels}",
                )
                for f in hub.frames:
                    self.assertTrue(f["bytes"].startswith(b"\xff\xd8"))
                    self.assertTrue(f["bytes"].endswith(b"\xff\xd9"))

                metric_keys: set[str] = set()
                for ev in hub.events:
                    if ev["kind"] == "metric":
                        for item in ev["payload"].get("items", []):
                            metric_keys.add(item["key"])
                self.assertIn("obs_right_gripper", metric_keys)
                self.assertIn("wla_rtt_ms", metric_keys)
                self.assertIn("wla_chunk_steps", metric_keys)
        finally:
            hub.close()

    def test_relay_unaffected_when_hub_is_down(self) -> None:
        """中控台完全拒连/宕机时，:8601 -> 上游双向转发仍必须 100% 无损且无延迟异常。"""
        dead_hub_port = _find_free_port()
        payload_req = pure_msgpack_pack(
            {
                "type": "get_action",
                "obs": {
                    "observation.images.cam_left_high": np.zeros((64, 64, 3), dtype=np.uint8),
                    "observation.state.right_gripper": np.array([1.0], dtype=np.float32),
                },
            }
        )
        payload_resp = pure_msgpack_pack(
            {"action.left_ee_rpy": np.zeros((1, 10, 6), dtype=np.float32)}
        )

        async def _scenario() -> tuple[bytes, bytes]:
            received_on_upstream: list[bytes] = []

            async def _upstream(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
                try:
                    raw_hdr = await reader.readuntil(b"\r\n\r\n")
                    ws_key = ""
                    for line in raw_hdr.decode("latin1").split("\r\n"):
                        if line.lower().startswith("sec-websocket-key:"):
                            ws_key = line.split(":", 1)[1].strip()
                    accept = base64.b64encode(
                        hashlib.sha1((ws_key + _WS_GUID).encode("ascii")).digest()
                    ).decode("ascii")
                    writer.write(
                        (
                            "HTTP/1.1 101 Switching Protocols\r\n"
                            "Upgrade: websocket\r\n"
                            "Connection: Upgrade\r\n"
                            f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
                        ).encode("ascii")
                    )
                    await writer.drain()
                    _, msg = await _ws_read_message(reader)
                    received_on_upstream.append(msg)
                    writer.write(_ws_build_frame(2, payload_resp, fin=True, masked=False))
                    await writer.drain()
                    await asyncio.sleep(0.05)
                finally:
                    writer.close()
                    try:
                        await writer.wait_closed()
                    except Exception:
                        pass

            srv = await asyncio.start_server(_upstream, "127.0.0.1", 0)
            up_port = int(srv.sockets[0].getsockname()[1])
            tap = WlaMonitorTap(
                listen_host="127.0.0.1",
                listen_port=0,
                upstream_url=f"ws://127.0.0.1:{up_port}",
                monitor_url=f"http://127.0.0.1:{dead_hub_port}",
                telemetry_timeout=0.1,
            )
            await tap.start()
            try:
                cr, cw = await asyncio.open_connection("127.0.0.1", tap.bound_port)
                ws_key = base64.b64encode(secrets.token_bytes(16)).decode("ascii")
                cw.write(
                    (
                        "GET / HTTP/1.1\r\n"
                        f"Host: 127.0.0.1:{tap.bound_port}\r\n"
                        "Upgrade: websocket\r\n"
                        "Connection: Upgrade\r\n"
                        f"Sec-WebSocket-Key: {ws_key}\r\n"
                        "Sec-WebSocket-Version: 13\r\n\r\n"
                    ).encode("ascii")
                )
                await cw.drain()
                hdr = await cr.readuntil(b"\r\n\r\n")
                self.assertIn(b"101 Switching Protocols", hdr)

                t0 = time.perf_counter()
                cw.write(_ws_build_frame(2, payload_req, fin=True, masked=True))
                await cw.drain()
                _, got_resp = await _ws_read_message(cr)
                rtt_ms = (time.perf_counter() - t0) * 1000.0
                self.assertLess(rtt_ms, 200.0, f"Hub 宕机时主转发不应被拖慢: {rtt_ms:.1f} ms")

                cw.close()
                await cw.wait_closed()
                return received_on_upstream[0], got_resp
            finally:
                await tap.stop()
                srv.close()
                await srv.wait_closed()

        up_got, client_got = asyncio.run(_scenario())
        self.assertEqual(up_got, payload_req)
        self.assertEqual(client_got, payload_resp)

    def test_real_websockets_library_interop(self) -> None:
        """若环境安装了第三方 websockets 库，验证真实 websockets 客户端/服务端经 :8601 完全互通。"""
        try:
            import websockets  # type: ignore[import-not-found]
        except Exception:
            self.skipTest("环境未安装 websockets 库，跳过互操作测试")

        hub = _MockHubServer()
        img = np.full((256, 256, 3), 90, dtype=np.uint8)
        req_bytes = pure_msgpack_pack(
            {
                "type": "get_action",
                "obs": {
                    "instruction": "pour latte art",
                    "observation.images.cam_left_high": img,
                    "observation.state.left_gripper": np.array([4.5], dtype=np.float32),
                },
            }
        )
        resp_bytes = pure_msgpack_pack(
            {
                "action.left_ee_rpy": np.zeros((1, 20, 6), dtype=np.float32),
                "action.left_gripper": np.ones((1, 20, 1), dtype=np.float32),
            }
        )

        async def _scenario() -> tuple[bytes, bytes]:
            seen_req: list[bytes] = []

            async def _handler(ws: Any) -> None:
                got = await ws.recv()
                seen_req.append(bytes(got))
                await ws.send(resp_bytes)

            async with websockets.serve(_handler, "127.0.0.1", 0) as ws_srv:
                up_port = int(ws_srv.sockets[0].getsockname()[1])
                tap = WlaMonitorTap(
                    listen_host="127.0.0.1",
                    listen_port=0,
                    upstream_url=f"ws://127.0.0.1:{up_port}",
                    monitor_url=hub.url,
                    max_fps=0.0,
                )
                await tap.start()
                try:
                    async with websockets.connect(f"ws://127.0.0.1:{tap.bound_port}") as client_ws:
                        await client_ws.send(req_bytes)
                        got_resp = bytes(await client_ws.recv())
                    if tap.telemetry is not None:
                        tap.telemetry.flush(timeout=1.5)
                    wait_deadline = time.monotonic() + 2.0
                    while time.monotonic() < wait_deadline:
                        with hub.lock:
                            if any(f["channel"] == "cam_high" for f in hub.frames):
                                break
                        await asyncio.sleep(0.05)
                    return seen_req[0], got_resp
                finally:
                    await tap.stop()

        try:
            got_up, got_cli = asyncio.run(_scenario())
            self.assertEqual(got_up, req_bytes)
            self.assertEqual(got_cli, resp_bytes)
            with hub.lock:
                self.assertTrue(any(f["channel"] == "cam_high" for f in hub.frames))
        finally:
            hub.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
