# Contributing to Embodied Hub

Thank you for considering contributing to **Embodied Hub**!

## Design Principles

Before submitting a pull request, please keep these core principles in mind:

1. **Zero Mandatory Core Dependencies**: The hub server, protocol, non-blocking telemetry SDK, and transparent WebSocket/MsgPack tap must run on pure Python standard library (Python 3.10+). Optional capabilities (e.g., `pillow`, `google-genai`, `numpy`) must degrade gracefully when absent.
2. **Physical Safety First**:
   - Real hardware skills must remain locked (`enabled: false`) by default and require explicit operator confirmation plus `--allow-real-hardware`.
   - Never use `shell=True` in subprocess scheduling; always validate parameters via declarative allowlists in `SkillRegistry`.
   - Preserve the `<5 ms` fast E-STOP keyword bypass and process-tree termination guarantees.
3. **Hardware-Agnostic Core**: Keep robot-specific scripts or vendor binaries out of core modules. Integrate custom robots via `skills.json`, `LiveTelemetryClient`, or `PolicyMonitorTap`.

## Development Setup

```bash
git clone https://github.com/Jacksonzz/embodied-hub.git
cd embodied-hub
pip install -e ".[dev]"
```

## Running Tests & Self-Checks

```bash
# Offline protocol, codec & safety guardrail check
embodied-hub check --offline

# Full unit test suite (works with either unittest or pytest)
python -m unittest discover -s tests -p "test_*.py" -v
```

## Pull Request Checklist

- [ ] All unit tests pass locally (`tests/test_hub_backend.py`, `tests/test_telemetry_and_tap.py`, `tests/test_oss_hygiene.py`).
- [ ] No private IP addresses, device serial numbers, API keys, or credentials are committed.
- [ ] Any new API endpoint or brain provider includes automated tests and documentation updates.
