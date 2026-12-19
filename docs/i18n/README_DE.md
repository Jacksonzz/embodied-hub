# Embodied Hub · Open-Source Robotik- & VLA-Leitstand

**Abhängigkeitsfreier Missions-Leitstand (reine Python-Standardbibliothek), `<0.05 ms` nicht-blockierendes Telemetrie-SDK, multimodaler KI-Sicherheits-Supervisor (OpenAI / Gemini Live / lokales vLLM & Ollama) und transparenter VLA-Policy-Tap.**

[English](../../README.md) | [简体中文](../../README_ZH.md) | [繁體中文](README_ZH_TW.md) | [日本語](README_JA.md) | [한국어](README_KO.md) | **Deutsch**

---

## Kernfunktionen

- **100vh Single-Screen Leitstand (`embodied-hub serve`)**
  - Adaptive Multi-Kamera-MJPEG-Wand (`head` / `left_wrist` / `right_wrist` + Browser-`pc_webcam`) mit normalisierten Canvas-HUD-Overlays.
  - Blackbox-Wiedergabe, Offline-Benchmark-Arena, universeller Roboter-Log-Inspektor und **6-sprachige Live-UI-Umschaltung** (English / 简体中文 / 繁體中文 / 日本語 / 한국어 / Deutsch mit automatischer Browser-Erkennung).
- **4 Industrielle Sicherheitsstufen**
  1. **Beobachter- vs. Operator-Trennung**: Standardmäßig schreibgeschützt; Steuer-Endpunkte erfordern `X-Hub-Operator-Token`.
  2. **Globaler Mutex**: Maximal eine verwaltete Aufgabe gleichzeitig (`409 Conflict`).
  3. **Hardware-Sperre ab Werk**: Reale Roboter-Skills sind standardmäßig deaktiviert und erfordern `--allow-real-hardware` sowie Bestätigung.
  4. **`<5 ms` Lokaler Not-Aus (E-STOP)**: Not-Aus-Button oder Schlüsselwörter umgehen LLM-Latenz sofort, setzen `control_delta.estop=true` und beenden den gesamten Kindprozessbaum.
- **Multi-Provider KI-Vision- & Sprach-Supervisor**
  - **OpenAI (`openai`)**: Kein externes SDK nötig — nur `OPENAI_API_KEY` für GPT-4o / 4.1 Vision-SSE, sichere Tool-Aufrufe und Whisper-Spracherkennung.
  - **Google Gemini Live (`gemini_live`)**: Vollduplex 16 kHz / 24 kHz Sprach- und Video-Interaktion.
  - **Lokales vLLM / Ollama / LM Studio (`local_openai`)**: Direktverbindung ohne Proxy + Stdlib-Energie-VAD + 6-Achsen-Richtungs-Guardrail.
- **Zero-Overhead Telemetrie-SDK (`embodied_hub.telemetry`)**: Kapazität-1-Mailbox + Circuit Breaker (`<0.05 ms` auf dem Echtzeit-Regelkreis).
- **Transparenter VLA-Policy-Tap (`embodied-hub tap`)**: Byte-exaktes `asyncio`-WebSocket-Relay + reiner Python-`msgpack_numpy`-Decoder für OpenPI / WLA ohne Code-Änderungen.

## 10-Sekunden-Schnellstart (ohne Hardware)

```bash
git clone https://github.com/Jacksonzz/embodied-hub.git
cd embodied-hub
pip install -e ".[vision]"

# Web-Leitstand + integrierte 3-Kamera-Simulation gemeinsam starten
embodied-hub serve --with-demo
```

Öffnen Sie **http://127.0.0.1:8788/** im Browser (die deutsche Oberfläche wird automatisch erkannt oder oben rechts umgeschaltet). Mit dem im Terminal angezeigten Einmal-Token können Sie den Operator-Modus entsperren.

## KI-Supervisor aktivieren

```bash
# OpenAI (ohne zusätzliches SDK)
export OPENAI_API_KEY="sk-..."
embodied-hub serve --with-demo --brain-provider openai

# Lokales Ollama / vLLM (kostenlos & offline)
embodied-hub serve --with-demo \
  --brain-provider local_openai \
  --local-brain-url http://127.0.0.1:11434/v1
```

Weitere Details finden Sie in [English README](../../README.md), [BRAIN_PROVIDERS.md](../BRAIN_PROVIDERS.md) und [SECURITY.md](../../SECURITY.md).

## Lizenz

[Apache License 2.0](../../LICENSE)
