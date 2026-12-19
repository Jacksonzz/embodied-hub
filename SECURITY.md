# Security & Physical Safety Policy

Embodied Hub bridges software telemetry, multimodal AI supervisors, and physical robotics workflows. Both **software security** and **physical robot safety** are first-class priorities.

## Built-In Safety Controls

1. **Observer vs. Operator Separation (Default Read-Only)**: Unauthenticated web viewers can inspect live streams and telemetry, while all skill executions, camera controls, brain commands, and E-STOP overrides require `X-Hub-Operator-Token`.
2. **Global Mutual Exclusion Lock**: At most one managed task can execute at a time (`409 Conflict` otherwise).
3. **Hardware Lock by Default**: Skills with `requires_real_hardware: true` are blocked unless enabled in `skills.json`, launched with `--allow-real-hardware`, and explicitly confirmed (`preflight_confirmed=true`). Local VLM providers are additionally hard-blocked from invoking hardware skills.
4. **Fast Local E-STOP (`<5 ms`)**: Emergency stop keywords bypass LLM inference immediately, freeze `control_delta.estop=true`, clear queued voice audio, and terminate the active child process tree.
5. **Strict Path & Injection Defenses**: All static asset, arena frame, and log reads enforce resolved-path containment (rejecting traversal with `403`); all skill commands are assembled as allowlisted `argv` arrays with `shell=False`; MsgPack deserialization strictly rejects Python object hooks.

## Physical Robotics Disclaimer

> **WARNING**: Software emergency stops (Web UI E-STOP, voice E-STOP, or API watchdogs) are **never a substitute for a physical hardware E-STOP button**. Always maintain a certified physical kill switch and clear workspace perimeter whenever operating real robotic actuators.

## Reporting a Vulnerability

If you discover a security vulnerability (path traversal, command injection, auth bypass, or safety guardrail bypass), please report it privately via GitHub Security Advisories rather than opening a public issue. Include reproduction steps and affected versions.
