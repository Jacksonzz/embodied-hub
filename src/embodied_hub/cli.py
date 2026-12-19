"""Embodied Hub 统一命令行入口 (`embodied-hub`)。

子命令：
- ``embodied-hub serve`` : 启动具身远程指挥舱 HTTP/MJPEG/SSE 服务（可选 ``--with-demo`` 一键拉起演示推流）
- ``embodied-hub demo``  : 启动零硬件三视角具身仿真演示推流器
- ``embodied-hub tap``   : 启动透明 WebSocket + MsgPack 策略推理旁路嗅探器
- ``embodied-hub check`` : 运行离线协议、安全护栏与编码自检
"""
from __future__ import annotations

import argparse
import sys
import threading
import time

from embodied_hub import protocol as proto


def _run_offline_check() -> int:
    from embodied_hub import brain_providers as bp
    from embodied_hub.log_parser import parse_robot_log
    from embodied_hub.state import make_placeholder_jpeg
    from embodied_hub.tap import pure_msgpack_pack, pure_msgpack_unpack

    checks: list[tuple[str, bool, str]] = []

    # 1. 协议与占位图自检
    jpg = make_placeholder_jpeg()
    checks.append(("placeholder_jpeg", jpg.startswith(b"\xff\xd8") and jpg.endswith(b"\xff\xd9"), f"{len(jpg)} bytes"))

    # 2. 纯 Python MsgPack 往返自检
    sample = {"task": "check", "step": 1, "ok": True, "vals": [0.1, -0.2, 0.3]}
    roundtrip = pure_msgpack_unpack(pure_msgpack_pack(sample))
    checks.append(("msgpack_roundtrip", roundtrip == sample, "pure-python codec ok"))

    # 3. <5ms 急停硬直通与方向护栏自检
    estop_ok = bp.is_fast_estop_text("急停") and bp.is_fast_estop_text("emergency stop now")
    fixed_args, note = bp.enforce_local_direction_sign_guard("往左偏5毫米", "nudge_xy", {"dy_mm": -5.0})
    sign_ok = fixed_args.get("dy_mm") == 5.0 and note is not None
    checks.append(("safety_guardrails", estop_ok and sign_ok, "fast-estop + direction-sign guard ok"))

    # 4. 通用日志解析自检
    parsed = parse_robot_log("[Stage 1] align err=2.4mm elapsed=1.2s\nWARN retry\nexit=0\n")
    checks.append(("log_parser", parsed["verdict"] == "WARN" and parsed["summary"]["stage_count"] == 1, parsed["verdict"]))

    all_ok = True
    for name, ok, detail in checks:
        tag = "PASS" if ok else "FAIL"
        print(f"[{tag}] {name}: {detail}", flush=True)
        if not ok:
            all_ok = False
    return 0 if all_ok else 1


def _run_serve_with_optional_demo(argv: list[str]) -> int:
    from embodied_hub import demo_sim, server

    with_demo = False
    clean_argv: list[str] = []
    for tok in argv:
        if tok == "--with-demo":
            with_demo = True
        else:
            clean_argv.append(tok)

    if not with_demo:
        return server.main(clean_argv)

    args = server.build_arg_parser().parse_args(clean_argv)
    srv = server.create_server(
        bind=args.bind,
        port=args.port,
        operator_token=args.operator_token,
        ingest_token=args.ingest_token,
        blackbox_dir=args.blackbox_dir,
        skills_file=args.skills_file,
        allow_real_hardware=args.allow_real_hardware,
        brain_provider=args.brain_provider,
        openai_base_url=args.openai_base_url,
        local_brain_url=args.local_brain_url,
        local_streaming_url=args.local_streaming_url,
        local_asr_url=args.local_asr_url,
        brain_fallback_to_gemini=(False if args.no_brain_fallback else None),
    )
    app = srv.app
    display_host = "127.0.0.1" if args.bind in ("0.0.0.0", "::") else args.bind
    monitor_url = f"http://127.0.0.1:{srv.server_port}"
    print("=" * 68, flush=True)
    print(f"Embodied Hub v{proto.HUB_VERSION} 已启动（含零硬件演示推流）", flush=True)
    print(f"  打开浏览器: http://{display_host}:{srv.server_port}/", flush=True)
    if app.scheduler.ephemeral_token_hint:
        print(f"  演示操控口令: {app.scheduler.ephemeral_token_hint}", flush=True)
    print("=" * 68, flush=True)

    def _demo_bg() -> None:
        time.sleep(0.4)
        demo_sim.run_demo_sim(
            monitor_url=monitor_url,
            ingest_token=app.scheduler.ingest_token,
            pattern="figure8",
            fps=8.0,
            duration=300.0,
        )

    t = threading.Thread(target=_demo_bg, name="embodied-hub-auto-demo", daemon=True)
    t.start()
    try:
        srv.serve_forever(poll_interval=0.4)
    except KeyboardInterrupt:
        print("\n正在优雅关闭 Embodied Hub...", flush=True)
    finally:
        srv.server_close()
    return 0


def main(argv: list[str] | None = None) -> int:
    raw = list(sys.argv[1:] if argv is None else argv)
    if not raw or raw[0] in ("-h", "--help"):
        parser = argparse.ArgumentParser(
            prog="embodied-hub",
            description="Embodied Hub — Open-source Mission Control Cockpit, Telemetry SDK & Policy Tap for Robotics / VLA",
        )
        parser.add_argument("-V", "--version", action="version", version=f"embodied-hub {proto.HUB_VERSION}")
        sub = parser.add_subparsers(dest="command")
        sub.add_parser("serve", help="Start the Embodied Hub web cockpit server (supports --with-demo)")
        sub.add_parser("demo", help="Run the zero-hardware 3-camera manipulation simulator")
        sub.add_parser("tap", help="Start the transparent WebSocket + MsgPack VLA policy monitor tap")
        sub.add_parser("check", help="Run offline protocol, codec, and safety guardrail self-check")
        parser.print_help()
        return 0

    if raw[0] in ("-V", "--version"):
        print(f"embodied-hub {proto.HUB_VERSION}")
        return 0

    cmd, rest = raw[0], raw[1:]
    if cmd == "serve":
        return _run_serve_with_optional_demo(rest)
    if cmd == "demo":
        from embodied_hub import demo_sim

        return demo_sim.main(rest)
    if cmd == "tap":
        from embodied_hub import tap

        return tap.main(rest)
    if cmd == "check":
        ap = argparse.ArgumentParser(prog="embodied-hub check")
        ap.add_argument("--offline", action="store_true", help="Run offline self-check (default)")
        ap.parse_args(rest)
        return _run_offline_check()

    print(f"Unknown command: {cmd!r}. Run 'embodied-hub --help' for usage.", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
