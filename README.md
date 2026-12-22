# Embodied Hub

**Zero-dependency mission control cockpit, `<0.05 ms` non-blocking telemetry SDK, multimodal AI safety supervisor (OpenAI / Gemini Live / local vLLM & Ollama), and transparent VLA policy tap for embodied AI and robotics.**

[![CI](https://github.com/Jacksonzz/embodied-hub/actions/workflows/ci.yml/badge.svg)](https://github.com/Jacksonzz/embodied-hub/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/embodied-hub.svg)](https://pypi.org/project/embodied-hub/)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB.svg)](pyproject.toml)
[![Dependencies](https://img.shields.io/badge/Core_Dependencies-0_(stdlib_only)-10b981.svg)](pyproject.toml)
[![Languages](https://img.shields.io/badge/i18n-EN_%7C_简中_%7C_繁中_%7C_日本語_%7C_한국어_%7C_DE-8b5cf6.svg)](README.md)

**English** | [简体中文](README_ZH.md) | [繁體中文](docs/i18n/README_ZH_TW.md) | [日本語](docs/i18n/README_JA.md) | [한국어](docs/i18n/README_KO.md) | [Deutsch](docs/i18n/README_DE.md)

---

<p align="center">
  <img src="docs/assets/bimanual_latte_pour.gif" alt="Embodied Hub live cockpit — 1:1 humanoid bimanual dexterous latte art physics simulation" width="100%" />
</p>
<p align="center">
  <em>Live Mission Cockpit running 1:1 humanoid bimanual dexterous latte-art pouring (5-finger anthropomorphic left hand + parallel right gripper) in real-time MuJoCo physics — 3-camera HUD overlays, 6-metric telemetry sparklines, 7-stage progress bar, and &lt;5 ms E-STOP. (<a href="docs/assets/cockpit_bimanual_latte.jpg">Full 1440×900 high-res snapshot</a>)</em>
</p>

---

## Why Embodied Hub?

Deploying Vision-Language-Action (VLA) models, MuJoCo simulations, or bimanual manipulation pipelines onto real robots exposes a painful engineering gap:

- **Control loops cannot block**: Sending debug frames or telemetry over the network must never stall a 50–500 Hz robot controller.
- **VLA / LLM supervision needs hard guardrails**: A hallucinated offset, sign flip, or accidental hardware trigger can damage expensive actuators.
- **Observability shouldn't rewrite your policy stack**: Inspecting WebSocket + MsgPack inference streams (e.g., OpenPI / LeRobot / custom VLA servers) should require zero changes to policy code.
- **No bloated frontend or heavy framework tax**: Robotics workstations and Jetson boards need tools that start in 1 second without Docker, Node.js, or 200 transitive packages.

**Embodied Hub** solves all four in a single pure-Python package.

## Key Features

- **Single-Screen 100vh Mission Cockpit (`embodied-hub serve`)**
  - Adaptive multi-camera MJPEG video wall (`head`, `left_wrist`, `right_wrist`, plus browser `pc_webcam` 4th view) with real-time HUD overlays (bounding boxes, points, servo arrows).
  - Live step progress timeline, 6-card telemetry sparklines, diagnostic snapshot lightbox, blackbox session replay, offline arena replay, and built-in robot log analyzer.
  - Dark / light themes, Debug / Presentation full-screen modes, and **6-language instant Web UI i18n** (`EN`, `简体中文`, `繁體中文`, `日本語`, `한국어`, `Deutsch`) with browser auto-detection.
- **4 Industrial Safety Locks**
  1. **Observer vs. Operator Auth (Read-Only by Default)**: Viewers watch safely; control endpoints require `X-Hub-Operator-Token`.
  2. **Global Mutual Exclusion Lock**: At most one managed task executes at a time (`409 Conflict` otherwise).
  3. **Real-Hardware Lock by Default**: Hardware skills require explicit `enabled: true`, `--allow-real-hardware`, and preflight confirmation (`confirm_hardware=true`).
  4. **Fast Local E-STOP (`<5 ms`)**: Emergency stop button or voice/text keywords (`estop`, `emergency stop`, `急停`) bypass LLM latency immediately, freeze `control_delta.estop=true`, clear audio queues, and kill the entire child process tree.
- **Multi-Provider AI Vision & Voice Supervisor**
  - **OpenAI (`openai`)**: Native support for GPT-4o / GPT-4.1 vision SSE streaming + structured tool calls + Whisper (`/v1/audio/transcriptions`) voice commands using `OPENAI_API_KEY` (zero extra SDK required).
  - **Google Gemini Live (`gemini_live`)**: Full-duplex 16 kHz / 24 kHz audio + live video + tool calls (`pip install embodied-hub[gemini]`).
  - **Local OpenAI-Compatible VLM (`local_openai`)**: Direct-connect to local **vLLM**, **Ollama**, or **LM Studio** (explicitly bypassing HTTP proxies) + built-in pure-stdlib 16 kHz PCM energy VAD + optional local ASR.
  - **Deterministic Guardrails**: Bounded `control_delta` clamping (`±10 mm` per step, `±40 mm` cumulative), 6-axis direction sign guard (prevents LLM left/right/up/down inversions), and hardware-skill blocking for local models.
- **Zero-Overhead Telemetry SDK (`embodied_hub.telemetry`)**
  - Capacity-1 overwrite mailbox per channel + bounded event queue + exponential-backoff circuit breaker.
  - Main control thread enqueue time is `<0.05 ms` and never raises exceptions when the hub is offline.
- **Transparent Policy Tap (`embodied-hub tap`)**
  - Pure-stdlib `asyncio` byte-exact WebSocket relay + zero-dependency pure-Python `msgpack` / `msgpack_numpy` read-only decoder (rejecting unsafe `object` deserialization).
  - Mirrors camera frames, prompts, states, action chunks, and inference RTT to the cockpit with zero code changes to your VLA server or client.

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Robot / Sim / Policy Sources"]
        S1["Custom Robot / MuJoCo / LeRobot<br/>(LiveTelemetryClient < 0.05ms)"]
        S2["VLA Client & Server<br/>(WebSocket + MsgPack)"]
        S3["Zero-Hardware Demo<br/>(embodied-hub demo)"]
    end

    TAP["Transparent Policy Tap<br/>(embodied-hub tap :8601)"]

    subgraph Hub["Embodied Hub Server (:8788, Pure Stdlib)"]
        API["REST / MJPEG / SSE API"]
        STATE["HubState + Blackbox + Control Delta"]
        SCHED["Declarative Skill Scheduler<br/>(4 Safety Locks + E-STOP Tree Kill)"]
        BRAIN["AI Vision & Voice Bridge<br/>(SafetyActionGuard + <5ms E-STOP + Sign Guard)"]
    end

    subgraph Providers["AI Brain Providers (Hot-Swappable)"]
        P1["OpenAI API<br/>(GPT-4o / 4.1 + Whisper)"]
        P2["Gemini Live<br/>(Full-Duplex Audio)"]
        P3["Local vLLM / Ollama<br/>(+ Local ASR + Stdlib VAD)"]
    end

    UI["100vh Web Mission Cockpit<br/>(Zero Build / Zero CDN)"]

    S1 --> API
    S3 --> API
    S2 <--> TAP
    TAP -. "Async Mirror" .-> API
    API <--> STATE
    SCHED <--> STATE
    BRAIN <--> STATE
    BRAIN <--> SCHED
    BRAIN <--> Providers
    API <--> UI
```

## 10-Second Quick Start (No Robot Required)

```bash
git clone https://github.com/Jacksonzz/embodied-hub.git
cd embodied-hub

# Core install has ZERO third-party dependencies.
# Add [vision] (Pillow) for crisp synthetic 3-camera rendering in the demo.
pip install -e ".[vision]"

# Launch the web cockpit + built-in 3-camera zero-hardware simulation together
embodied-hub serve --with-demo
```

Open **http://127.0.0.1:8788/** in your browser. Copy the one-time operator token printed in the terminal to unlock **Operator Mode**, test the real-time closed-loop nudging buttons (`←Left 5mm`, `↑Up 5mm`, `Tilt -3°`), trigger a fault drill, or press the red **E-STOP** button.

## Enable AI Vision & Voice Supervision

### Option A: OpenAI (Zero Extra SDK Required)

```bash
export OPENAI_API_KEY="sk-..."
# Optional: custom OpenAI-compatible gateway
# export OPENAI_BASE_URL="https://api.openai.com/v1"

embodied-hub serve --with-demo --brain-provider openai
```

### Option B: Local vLLM / Ollama (Free & Offline)

```bash
embodied-hub serve --with-demo \
  --brain-provider local_openai \
  --local-brain-url http://127.0.0.1:11434/v1
```

### Option C: Google Gemini Live (Full-Duplex Native Voice)

```bash
pip install -e ".[vision,gemini]"
export GEMINI_API_KEY="..."
embodied-hub serve --with-demo --brain-provider gemini_live
```

See [docs/BRAIN_PROVIDERS.md](docs/BRAIN_PROVIDERS.md) for hot-switching providers at runtime via `POST /api/brain/provider`, local ASR + VAD setup, and automatic fallback rules.

## Integrate Your Own Robot in 10 Lines

```python
from embodied_hub.telemetry import LiveTelemetryClient

with LiveTelemetryClient("http://127.0.0.1:8788", source="my_robot") as hub:
    hub.start_session("Pick & Place", steps=[{"id": "s1", "label": "Grasp"}])
    hub.push_step("s1", "running")
    hub.push_frame(frame_bgr, channel="head", fps=15.0)
    hub.push_metric([{"key": "err_mm", "label": "Residual", "value": 1.8, "unit": "mm"}])
    hub.push_step("s1", "done")
```

See a complete runnable script in [examples/custom_robot_telemetry.py](examples/custom_robot_telemetry.py).

## Transparent VLA Policy Tap (`embodied-hub tap`)

Monitor any WebSocket + MsgPack VLA server (such as OpenPI or custom policy endpoints) without modifying a single line of client or server code:

```bash
# Relay :8601 -> ws://127.0.0.1:8600 and mirror observations & RTT to :8788
embodied-hub tap \
  --listen-port 8601 \
  --upstream-url ws://127.0.0.1:8600 \
  --monitor-url http://127.0.0.1:8788
```

Then point your robot client to `ws://<host>:8601`. Every packet is forwarded byte-for-byte first, and decoded asynchronously in a background thread. Even if the cockpit goes down, your policy loop continues unaffected.

## Testing & Verification

```bash
# Offline protocol, MsgPack codec & guardrail self-check
embodied-hub check --offline

# Full automated test suite (40+ tests covering safety locks, OpenAI/Gemini/local brains, SDK & tap)
python -m unittest discover -s tests -p "test_*.py" -v
```

## Safety Disclaimer

Software emergency stops and AI guardrails are strictly supplementary protections. **Never rely on software E-STOP alone when operating physical robots.** Always keep a certified hardware E-STOP within reach. See [SECURITY.md](SECURITY.md).

## License

Licensed under the [Apache License 2.0](LICENSE).
