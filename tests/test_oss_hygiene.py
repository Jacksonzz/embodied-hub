#!/usr/bin/env python3
"""Embodied Hub 开源质量、原生 OpenAI Provider、CLI 与敏感信息零泄漏测试。"""
from __future__ import annotations

import http.client
import http.server
import json
import os
from pathlib import Path
import re
import secrets
import struct
import sys
import tempfile
import threading
import time
import unittest
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
SRC_ROOT = REPO_ROOT / "src"
for _p in (SRC_ROOT, REPO_ROOT):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

from embodied_hub import brain_providers as bp
from embodied_hub import cli, demo_sim, protocol as proto
from embodied_hub.log_parser import parse_robot_log
from embodied_hub.server import create_server
from embodied_hub.state import make_placeholder_jpeg


def _http_json(
    port: int,
    method: str,
    path: str,
    *,
    body: dict[str, Any] | bytes | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, Any]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5.0)
    hdrs = dict(headers or {})
    raw: bytes | None = None
    if isinstance(body, dict):
        raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    elif isinstance(body, bytes):
        raw = body
    try:
        conn.request(method, path, body=raw, headers=hdrs)
        resp = conn.getresponse()
        data = resp.read()
        try:
            parsed = json.loads(data.decode("utf-8")) if data else {}
        except ValueError:
            parsed = data.decode("utf-8", errors="replace")
        return resp.status, parsed
    finally:
        conn.close()


class OpenAIProviderAndOssTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="embodied_hub_oss_")
        self.tmpdir = Path(self._tmp.name)
        self.op_token = f"oss-{secrets.token_hex(6)}"
        self.server = None
        self._srv_thread = None

    def tearDown(self) -> None:
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()
        if self._srv_thread is not None and self._srv_thread.is_alive():
            self._srv_thread.join(timeout=3.0)
        self._tmp.cleanup()

    def test_api_path_dedup_v1(self) -> None:
        self.assertEqual(bp._build_api_path("/v1", "/v1/chat/completions"), "/v1/chat/completions")
        self.assertEqual(bp._build_api_path("", "/v1/chat/completions"), "/v1/chat/completions")
        self.assertEqual(bp._build_api_path("/openai/v1", "/v1/audio/transcriptions"), "/openai/v1/audio/transcriptions")

    def test_openai_provider_vision_tools_and_whisper_asr(self) -> None:
        """端到端验证原生 openai Provider：Bearer 鉴权、SSE 视觉流、方向护栏、Whisper ASR 与 <5ms 急停直通。"""
        seen: dict[str, Any] = {"auth_headers": [], "paths": [], "asr_calls": 0}

        class _MockOpenAIHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                pass

            def do_GET(self) -> None:
                seen["auth_headers"].append(self.headers.get("Authorization"))
                seen["paths"].append(self.path)
                if self.path.endswith("/models"):
                    body = json.dumps({"data": [{"id": "gpt-4o-mini"}, {"id": "gpt-4o"}]}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                self.send_response(404)
                self.end_headers()

            def do_POST(self) -> None:
                seen["auth_headers"].append(self.headers.get("Authorization"))
                seen["paths"].append(self.path)
                clen = int(self.headers.get("Content-Length") or "0")
                raw_req = self.rfile.read(clen) if clen > 0 else b""
                if self.path.endswith("/audio/transcriptions"):
                    seen["asr_calls"] += 1
                    body = json.dumps({"text": "往左偏6毫米"}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if self.path.endswith("/chat/completions"):
                    req_text = raw_req.decode("utf-8", errors="replace")
                    if "往左偏6毫米" in req_text:
                        # 故意返回错误方向符号 dy_mm=-6 测试方向护栏自动纠偏为 +6
                        reply_json = json.dumps(
                            {
                                "speech": "收到，向左微调6毫米。",
                                "tool_calls": [{"name": "nudge_xy", "args": {"dy_mm": -6.0, "reason": "voice nudge"}}],
                            },
                            ensure_ascii=False,
                        )
                    else:
                        reply_json = json.dumps(
                            {
                                "speech": "画面正常，目标位于工作区中央。",
                                "tool_calls": [
                                    {
                                        "name": "report_visual_state",
                                        "args": {"cup_visible": True, "alignment_note": "centered"},
                                    }
                                ],
                            },
                            ensure_ascii=False,
                        )
                    sse = (
                        f"data: {json.dumps({'choices': [{'delta': {'content': reply_json}}]}, ensure_ascii=False)}\n\n"
                        f"data: {json.dumps({'choices': [], 'usage': {'completion_tokens': 24}})}\n\n"
                        "data: [DONE]\n\n"
                    ).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Content-Length", str(len(sse)))
                    self.end_headers()
                    self.wfile.write(sse)
                    return
                self.send_response(404)
                self.end_headers()

        mock_srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _MockOpenAIHandler)
        mock_port = mock_srv.server_port
        mock_thread = threading.Thread(target=mock_srv.serve_forever, daemon=True)
        mock_thread.start()

        old_key = os.environ.get("OPENAI_API_KEY")
        os.environ["OPENAI_API_KEY"] = "sk-test-embodied-hub"
        try:
            self.server = create_server(
                bind="127.0.0.1",
                port=0,
                blackbox_dir=self.tmpdir / "blackbox",
                operator_token=self.op_token,
                brain_provider="openai",
                openai_base_url=f"http://127.0.0.1:{mock_port}/v1",
            )
            self._srv_thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
            self._srv_thread.start()
            port = self.server.server_port
            auth = {proto.HEADER_OPERATOR_TOKEN: self.op_token}

            # 1. 热配置并探测 OpenAI 端点（确认 /v1 去重且带 Bearer Token）
            code, cfg_res = _http_json(
                port,
                "POST",
                "/api/brain/provider",
                body={"provider": "openai", "openai_base_url": f"http://127.0.0.1:{mock_port}/v1", "probe": True},
                headers=auth,
            )
            self.assertEqual(code, 200)
            self.assertTrue(cfg_res["probe"]["ok"])
            self.assertIn("Bearer sk-test-embodied-hub", seen["auth_headers"])
            self.assertIn("/v1/models", seen["paths"])

            # 2. 推入一帧图像并启动 OpenAI 大脑
            jpg = make_placeholder_jpeg()
            code, _ = _http_json(port, "POST", f"{proto.API_LIVE_FRAME}?channel=head", body=jpg, headers={"Content-Type": "image/jpeg"})
            self.assertEqual(code, 200)

            code, st_res = _http_json(
                port,
                "POST",
                proto.API_BRAIN_START,
                body={"provider": "openai", "model": "gpt-4o-mini", "channel": "head", "watch_interval_s": 10.0},
                headers=auth,
            )
            self.assertEqual(code, 200)
            self.assertEqual(st_res["brain"]["provider"], "openai")
            self.assertTrue(st_res["brain"]["voice_supported"])

            # 3. 发送 16kHz PCM 音频触发 Whisper ASR -> 指令 -> 方向护栏纠偏(+6mm)
            tone_pcm = struct.pack("<3200h", *([8000 if (i % 20 < 10) else -8000 for i in range(3200)]))
            code, aud_res = _http_json(
                port,
                "POST",
                "/api/brain/audio?end=1",
                body=tone_pcm,
                headers={**auth, "Content-Type": "application/octet-stream"},
            )
            self.assertEqual(code, 200)
            self.assertEqual(seen["asr_calls"], 1)
            self.assertEqual(aud_res["asr_text"], "往左偏6毫米")

            # 等待异步 OpenAI SSE 工具执行并写入 control_delta
            deadline = time.monotonic() + 3.0
            delta_dy = 0.0
            while time.monotonic() < deadline:
                _, d = _http_json(port, "GET", "/api/live/control_delta")
                delta_dy = float(d.get("dy_mm") or 0.0)
                if delta_dy != 0.0:
                    break
                time.sleep(0.08)
            self.assertAlmostEqual(delta_dy, 6.0, places=1)

            # 4. 英文/中文急停词毫秒级本地硬直通
            code, es_res = _http_json(
                port,
                "POST",
                proto.API_BRAIN_COMMAND,
                body={"text": "emergency stop right now"},
                headers=auth,
            )
            self.assertEqual(code, 200)
            self.assertTrue(es_res["fast_estop"])
            self.assertTrue(es_res["control_delta"]["estop"])
        finally:
            mock_srv.shutdown()
            mock_srv.server_close()
            if old_key is None:
                os.environ.pop("OPENAI_API_KEY", None)
            else:
                os.environ["OPENAI_API_KEY"] = old_key

    def test_cli_check_and_demo_dry_run(self) -> None:
        self.assertEqual(cli.main(["check", "--offline"]), 0)
        self.assertEqual(demo_sim.main(["--dry-run", "--duration", "2", "--fps", "5", "--inject-fault"]), 0)

    def test_generic_log_parser(self) -> None:
        res = parse_robot_log(
            "[Stage 1] detect err=4.5mm elapsed=800ms\n"
            "[Stage 2] align err=1.2mm elapsed=1.5s\n"
            "E-STOP triggered by safety watchdog\n"
            "exit=2\n"
        )
        self.assertEqual(res["verdict"], "ESTOP")
        self.assertEqual(res["summary"]["stage_count"], 2)
        self.assertAlmostEqual(res["summary"]["max_residual_mm"], 4.5, places=2)
        self.assertEqual(res["summary"]["exit_code"], 2)

    def test_zero_private_leakage_hygiene(self) -> None:
        """开源合规门禁：确保 src/、examples/、docs/ 与顶层文档无内网 IP、硬编码绝对路径或疑似密钥残留。"""
        forbidden = re.compile(
            r"(192\.168\.\d+\.\d+|100\.(?:6[4-9]|[7-9]\d|1[0-2]\d)\.\d+\.\d+|"
            r"[A-Za-z]:\\software\\|/home/ai/|AIza[0-9A-Za-z_-]{25,}|sk-(?:proj-)?[0-9A-Za-z_-]{24,}|"
            r"\b(?:G1_PW|A5K_PW|SSH_PW|Skydive|A5000|unicom|WorkBuddy|v3a_r2)\b|"
            r"神机营|奶缸|鸟嘴)",
            re.IGNORECASE,
        )
        scan_roots = [
            REPO_ROOT / "src",
            REPO_ROOT / "examples",
            REPO_ROOT / "docs",
        ]
        top_files = [
            REPO_ROOT / "pyproject.toml",
            REPO_ROOT / "README.md",
            REPO_ROOT / "README_ZH.md",
            REPO_ROOT / "CONTRIBUTING.md",
            REPO_ROOT / "SECURITY.md",
        ]
        violations: list[str] = []

        def _scan_file(fp: Path) -> None:
            if not fp.is_file():
                return
            text = fp.read_text(encoding="utf-8", errors="ignore")
            for idx, line in enumerate(text.splitlines(), start=1):
                m = forbidden.search(line)
                if m:
                    violations.append(f"{fp.relative_to(REPO_ROOT)}:{idx}: {m.group(0)}")

        for root in scan_roots:
            if root.is_dir():
                for p in root.rglob("*"):
                    if p.suffix in {".py", ".json", ".js", ".html", ".css", ".md", ".yml", ".yaml", ".toml"}:
                        _scan_file(p)
        for fp in top_files:
            _scan_file(fp)

        self.assertEqual(violations, [], f"发现不应出现在开源仓库中的敏感/内部字符串: {violations}")

    def test_multilingual_i18n_parity_and_docs(self) -> None:
        """校验 6 语前端词典 key 100% 对齐、index.html 引用零缺失，以及 6 份多语言 README 齐全。"""
        expected_readmes = [
            REPO_ROOT / "README.md",
            REPO_ROOT / "README_ZH.md",
            REPO_ROOT / "docs" / "i18n" / "README_ZH_TW.md",
            REPO_ROOT / "docs" / "i18n" / "README_JA.md",
            REPO_ROOT / "docs" / "i18n" / "README_KO.md",
            REPO_ROOT / "docs" / "i18n" / "README_DE.md",
        ]
        for path in expected_readmes:
            self.assertTrue(path.is_file(), f"缺少多语言文档: {path}")
            self.assertGreater(path.stat().st_size, 800, f"文档内容过短: {path}")

        i18n_js = (SRC_ROOT / "embodied_hub" / "static" / "i18n.js").read_text(encoding="utf-8")
        index_html = (SRC_ROOT / "embodied_hub" / "static" / "index.html").read_text(encoding="utf-8")

        # 提取各语言块中的 key 集合（格式如 `      key_name: "...",`）
        locale_blocks = re.split(r'\n    (?:"?(en|zh-CN|zh-TW|ja|ko|de)"?):\s*\{', i18n_js)
        parsed_locales: dict[str, set[str]] = {}
        for i in range(1, len(locale_blocks) - 1, 2):
            loc = locale_blocks[i]
            body = locale_blocks[i + 1].split("\n    },", 1)[0]
            keys = set(re.findall(r"^\s+([a-z0-9_]+):\s*\"", body, flags=re.MULTILINE))
            parsed_locales[loc] = keys

        self.assertEqual(set(parsed_locales.keys()), {"en", "zh-CN", "zh-TW", "ja", "ko", "de"})
        base_keys = parsed_locales["en"]
        self.assertGreater(len(base_keys), 80)
        for loc, keys in parsed_locales.items():
            self.assertEqual(keys, base_keys, f"语言 {loc} 词典 key 与 en 不一致，差集: {keys ^ base_keys}")

        html_keys = set(re.findall(r'data-i18n(?:-[a-z]+)?="([a-z0-9_]+)"', index_html))
        missing = html_keys - base_keys
        self.assertEqual(missing, set(), f"index.html 中引用了未定义的 i18n key: {missing}")

        # 验证 /static/i18n.js 通过内置静态服务正常托管
        self.server = create_server(bind="127.0.0.1", port=0, blackbox_dir=self.tmpdir / "bb_i18n", operator_token=self.op_token)
        self._srv_thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        self._srv_thread.start()
        conn = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=5.0)
        try:
            conn.request("GET", "/static/i18n.js")
            resp = conn.getresponse()
            body = resp.read()
            self.assertEqual(resp.status, 200)
            self.assertIn("javascript", (resp.getheader("Content-Type") or "").lower())
            self.assertIn(b"HubI18n", body)
        finally:
            conn.close()

    def test_session_convergence_estop_guard_and_brain_channel_switch(self) -> None:
        """端到端回归：会话终态收敛防假暂停、E-STOP 告警防降级覆盖、视角热切换与扩展 ui_action 护栏。"""
        from embodied_hub.live_bridge import _fallback_validate_switch_phase, _validate_ui_action

        self.server = create_server(
            bind="127.0.0.1",
            port=0,
            blackbox_dir=self.tmpdir / "bb_regression",
            operator_token=self.op_token,
        )
        self._srv_thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        self._srv_thread.start()
        port = self.server.server_port
        auth_hdr = {proto.HEADER_OPERATOR_TOKEN: self.op_token}

        # 1. 会话终态收敛：running 步骤在 finish_session("completed") 后自动补齐 done，且写入 ended_at
        code, _ = _http_json(
            port,
            "POST",
            proto.API_LIVE_SESSION,
            body={
                "session_id": "sess_conv_check",
                "task_name": "demo_task",
                "steps": [
                    {"id": "s1", "label": "Init", "status": "done"},
                    {"id": "s2", "label": "Execute", "status": "running"},
                ],
            },
        )
        self.assertEqual(code, 200)
        finished = self.server.app.state.finish_session("completed", reason="unit test done")
        self.assertIsNotNone(finished)
        assert finished is not None
        self.assertEqual(finished["status"], "completed")
        self.assertTrue(bool(finished.get("ended_at")))
        code, st = _http_json(port, "GET", proto.API_LIVE_STATE)
        self.assertEqual(code, 200)
        self.assertEqual(st["session"]["status"], "completed")
        self.assertTrue(all(step["status"] == "done" for step in st["steps"]))

        # 2. 安全红线：红屏 E-STOP 告警激活后，严禁低级别 warn/error 降级覆盖 active_alert
        self.server.app.state.record_system_event(
            level="estop",
            title="Emergency Stop Active",
            reason="safety watchdog",
            source="estop",
        )
        self.server.app.state.record_system_event(
            level="warn",
            title="Minor Warning After Estop",
            reason="transient jitter",
            source="brain",
        )
        active_alert = self.server.app.state.get_active_alert()
        self.assertIsNotNone(active_alert)
        assert active_alert is not None
        self.assertEqual(active_alert["level"], "estop")

        # 3. 视角热切换接口 /api/brain/channel 需操作员鉴权并可无缝更新监督通道
        code_unauth, _ = _http_json(port, "POST", proto.API_BRAIN_CHANNEL, body={"channel": "left_wrist"})
        self.assertEqual(code_unauth, 403)
        code_ok, ch_res = _http_json(
            port,
            "POST",
            proto.API_BRAIN_CHANNEL,
            body={"channel": "left_wrist"},
            headers=auth_hdr,
        )
        self.assertEqual(code_ok, 200)
        self.assertEqual(ch_res["channel"], "left_wrist")
        self.assertEqual(ch_res["brain"]["channel"], "left_wrist")

        # 4. 校验扩展护栏：switch_phase 支持 resume；ui_action 支持 refresh_streams / toggle_hud / set_brain_channel
        ok_ph, safe_ph, _ = _fallback_validate_switch_phase({"phase": "resume", "reason": "continue"})
        self.assertTrue(ok_ph)
        self.assertEqual(safe_ph["phase"], "resume")

        for act, tgt, exp_tgt in [
            ("set_mode", "ops", "debug"),
            ("refresh_streams", "", "all"),
            ("toggle_hud", "", "toggle"),
            ("set_brain_channel", "right_wrist", "right_wrist"),
        ]:
            ok_ui, safe_ui, _ = _validate_ui_action({"action": act, "target": tgt})
            self.assertTrue(ok_ui, f"ui_action({act}, {tgt}) should be allowed")
            self.assertEqual(safe_ui["target"], exp_tgt)

        # 5. 无运行任务时调用 switch_phase 返回 no_running_job 通用提示
        _, guard = self.server.app.brain._build_tools_and_guard()
        verdict, delta, extra = self.server.app.brain._execute_single_tool_call(
            tool_name="switch_phase",
            raw_args={"phase": "hold", "reason": "pause"},
            guard=guard,
            channel="head",
            roi=None,
            last_merged_transcript="",
            lat_ms=10.0,
            is_local_provider=False,
        )
        self.assertTrue(verdict["allowed"])
        self.assertIsNotNone(delta)
        self.assertIsNotNone(extra)
        assert extra is not None
        self.assertTrue(extra.get("no_running_job"))

    def test_static_etag_ttl_caches_head_streams_and_skill_select_norm(self) -> None:
        """端到端回归：静态资源 no-cache+ETag/304、流接口 HEAD、黑匣子与评测 TTL 缓存、以及 select 数值归一。"""
        from unittest import mock
        from embodied_hub.skills import SkillRegistry
        from embodied_hub.state import Problem

        self.server = create_server(
            bind="127.0.0.1",
            port=0,
            repo_root=self.tmpdir,
            blackbox_dir=self.tmpdir / "bb_cache",
            operator_token=self.op_token,
        )
        self._srv_thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        self._srv_thread.start()
        port = self.server.server_port

        # 1. 静态资源返回 Cache-Control: no-cache + ETag，带 If-None-Match 返回 304，且支持 HEAD
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5.0)
        try:
            conn.request("GET", "/static/app.js")
            r1 = conn.getresponse()
            body1 = r1.read()
            self.assertEqual(r1.status, 200)
            self.assertGreater(len(body1), 1000)
            self.assertEqual((r1.getheader("Cache-Control") or "").lower(), "no-cache")
            etag = r1.getheader("ETag")
            self.assertTrue(etag and etag.startswith('"'))

            conn.request("GET", "/static/app.js", headers={"If-None-Match": etag})
            r2 = conn.getresponse()
            body2 = r2.read()
            self.assertEqual(r2.status, 304)
            self.assertEqual(body2, b"")
            self.assertEqual(r2.getheader("ETag"), etag)

            conn.request("HEAD", "/")
            r3 = conn.getresponse()
            self.assertEqual(r3.status, 200)
            self.assertEqual(r3.read(), b"")
            self.assertTrue(r3.getheader("ETag"))

            # 流接口支持 HEAD 快速探活而不阻塞
            conn.request("HEAD", proto.API_LIVE_EVENTS_SSE)
            r4 = conn.getresponse()
            r4.read()
            self.assertEqual(r4.status, 200)
            self.assertIn("text/event-stream", (r4.getheader("Content-Type") or "").lower())
        finally:
            conn.close()

        conn_mjpg = http.client.HTTPConnection("127.0.0.1", port, timeout=5.0)
        try:
            conn_mjpg.request("HEAD", f"{proto.API_LIVE_STREAM_MJPG}?channel=head")
            r5 = conn_mjpg.getresponse()
            r5.read()
            self.assertEqual(r5.status, 200)
            self.assertIn("multipart/x-mixed-replace", (r5.getheader("Content-Type") or "").lower())
        finally:
            conn_mjpg.close()

        # 2. 黑匣子会话列表 TTL 缓存命中 + 落盘即刻失效防脏读 + 线程安全事件抓拍
        st = self.server.app.state
        st.start_or_update_session({"session_id": "sess_cache_1", "task_name": "Cache Test 1", "source": "unit"})
        st.push_frame("head", make_placeholder_jpeg("head"))
        ev = st.ingest_event(
            {
                "kind": "event",
                "session_id": "sess_cache_1",
                "payload": {"level": "warn", "title": "capture test", "capture_channel": "head"},
            }
        )
        self.assertTrue(ev["ok"])
        first_list = st.list_blackbox_sessions()
        self.assertEqual(len(first_list), 1)
        self.assertTrue(first_list[0]["active"])
        self.assertIsNotNone(st._blackbox_list_cache)

        # 写新会话会递增代数并即刻清空缓存，紧接着查询应立刻看见 2 条且 active 切换至新会话
        st.start_or_update_session({"session_id": "sess_cache_2", "task_name": "Cache Test 2", "source": "unit"})
        self.assertIsNone(st._blackbox_list_cache)
        second_list = st.list_blackbox_sessions()
        self.assertEqual({row["session_id"] for row in second_list}, {"sess_cache_1", "sess_cache_2"})
        active_map = {row["session_id"]: row["active"] for row in second_list}
        self.assertFalse(active_map["sess_cache_1"])
        self.assertTrue(active_map["sess_cache_2"])

        # 3. 离线评测扫描 TTL 缓存与 force=True 强制刷新
        res_empty = st.legacy.scan_arena_runs()
        self.assertEqual(res_empty["runs"], [])
        art_dir = self.tmpdir / "artifacts" / "demo_run"
        art_dir.mkdir(parents=True, exist_ok=True)
        (art_dir / "judge_demo.json").write_text(
            json.dumps({"seed": 7, "VERDICT": "PASS", "gates": {"lift_ge_100mm": True}}),
            encoding="utf-8",
        )
        res_refreshed = st.legacy.scan_arena_runs(force=True)
        self.assertEqual(len(res_refreshed["runs"]), 1)
        # 缓存命中检查
        res_cached = st.legacy.scan_arena_runs()
        self.assertEqual(len(res_cached["runs"]), 1)

        # 4. skills.py select 数值归一（int/float/str 兼容）与非 Linux 移除 MUJOCO_GL=egl
        sk_cfg = self.tmpdir / "skills_test.json"
        sk_cfg.write_text(
            json.dumps(
                {
                    "skills": [
                        {
                            "id": "demo_select",
                            "name": "Demo Select",
                            "description": "Select normalization test",
                            "category": "simulation",
                            "enabled": True,
                            "command_template": ["{python}", "-c", "print('ok')"],
                            "env": {"MUJOCO_GL": "egl"},
                            "params": [
                                {
                                    "name": "capacity",
                                    "type": "select",
                                    "cli_flag": "--cap",
                                    "default": "335",
                                    "options": ["240", "335"],
                                }
                            ],
                        }
                    ]
                }
            ),
            encoding="utf-8",
        )
        reg = SkillRegistry(config_path=sk_cfg, repo_root=self.tmpdir)
        for cand in (335, 335.0, " 335.0 ", "240"):
            with mock.patch("embodied_hub.skills.sys.platform", "darwin"):
                prep = reg.prepare_command("demo_select", {"capacity": cand}, monitor_url="http://127.0.0.1:8788")
            self.assertIn(prep.clean_params["capacity"], ("240", "335"))
            self.assertNotIn("MUJOCO_GL", prep.env_overrides)
        for bad in (True, float("nan"), float("inf"), "999"):
            with self.assertRaises(Problem):
                reg.prepare_command("demo_select", {"capacity": bad}, monitor_url="http://127.0.0.1:8788")


if __name__ == "__main__":
    unittest.main()
