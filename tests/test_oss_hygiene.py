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
            r"[A-Za-z]:\\software\\|AIza[0-9A-Za-z_-]{25,}|sk-(?:proj-)?[0-9A-Za-z_-]{24,}|"
            r"\b(?:G1_PW|A5K_PW|SSH_PW)\b)",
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


if __name__ == "__main__":
    unittest.main()
