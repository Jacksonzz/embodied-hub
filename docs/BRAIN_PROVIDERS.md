# Multi-Provider AI Brain Guide

Embodied Hub decouples the supervision UI and deterministic safety guardrails from the underlying Vision-Language / Audio model. You can hot-switch providers without restarting the server.

## Supported Providers

| Provider | Protocol | Requirements | Voice Support | Best For |
| --- | --- | --- | --- | --- |
| `openai` | OpenAI `/v1/chat/completions` SSE + `/v1/audio/transcriptions` | `OPENAI_API_KEY` (zero extra SDK) | Yes (built-in 16 kHz energy VAD + Whisper) | Fast cloud vision supervision, tool calling, OpenAI-compatible gateways |
| `gemini_live` | Google Gemini Live `v1beta` WebSocket | `GEMINI_API_KEY` + `pip install google-genai` | Yes (native 16 kHz / 24 kHz full-duplex audio) | Natural bilingual conversation with barge-in |
| `local_openai` (alias `local_ov25_openai`) | Local OpenAI-compatible SSE (vLLM / Ollama / LM Studio) | `--local-brain-url http://127.0.0.1:8000` | Optional via `--local-asr-url` | Offline, zero-cost, low-latency local inference |
| `local_streaming` (alias `local_ov25_streaming`) | Continuous streaming watch service | `--local-streaming-url` | Optional via `--local-asr-url` | High-FPS passive anomaly monitoring (`<silence>` gating) |
| `auto` | Probes local endpoint (1.5 s) → falls back to `openai` → `gemini_live` | Any configured provider | Provider-dependent | Everyday development with automatic resilience |

## Built-In Deterministic Guardrails (All Providers)

1. **`<5 ms` Fast E-STOP Bypass**: Any voice transcript or text command matching `estop`, `emergency stop`, `急停`, `立刻停`, `别动` immediately freezes `control_delta.estop=true`, clears queued TTS/audio, and kills running child processes without waiting for the LLM.
2. **6-Axis Direction Sign Guard**: Deterministic axis validation ensures an explicit directional instruction (e.g., "move left 5 mm" / "往左偏 5 毫米") cannot be executed with an inverted sign.
3. **Bounded `control_delta` Clamping**: Every `nudge_xy`, `nudge_z`, and `adjust_tilt` call is clamped both per-step (`±10 mm`, `±5°`) and cumulatively (`±40 mm XY`, `±30 mm Z`, `±15°`).
4. **Hardware Skill Lock**: Local VLM providers are strictly prevented from invoking skills with `requires_real_hardware: true`. Cloud providers require explicit two-step confirmation (`confirm_hardware=true`) and server launch with `--allow-real-hardware`.

## Environment Variables

```bash
# OpenAI (or OpenAI-compatible gateway)
export OPENAI_API_KEY="sk-..."
export OPENAI_BASE_URL="https://api.openai.com/v1"
export HUB_OPENAI_MODEL="gpt-4o-mini"
export HUB_OPENAI_ASR_MODEL="whisper-1"

# Google Gemini Live
export GEMINI_API_KEY="..."

# Local OpenAI-compatible VLM & optional local ASR
export HUB_LOCAL_BRAIN_URL="http://127.0.0.1:8000"
export LOCAL_ASR_URL="http://127.0.0.1:8020"

# Default provider selection
export HUB_BRAIN_PROVIDER="auto"
```

## Runtime Hot-Switch API (`POST /api/brain/provider`)

Switch engines or probe connectivity without restarting Embodied Hub:

```bash
curl -X POST http://127.0.0.1:8788/api/brain/provider \
  -H "Content-Type: application/json" \
  -H "X-Hub-Operator-Token: <your-operator-token>" \
  -d '{
    "provider": "openai",
    "openai_base_url": "https://api.openai.com/v1",
    "probe": true,
    "restart_if_running": true
  }'
```
