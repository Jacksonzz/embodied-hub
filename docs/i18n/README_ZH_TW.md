# Embodied Hub · 開源具身智慧遠端指揮艙

**純 Python 零強依賴的具身智慧遠端指揮艙、`<0.05 ms` 防阻塞遙測推流 SDK、多模態 AI 語音視覺安全監督大腦（支援 OpenAI / Gemini Live / 本地 vLLM & Ollama），以及零侵入透明 VLA 策略旁路嗅探器。**

[English](../../README.md) | [简体中文](../../README_ZH.md) | **繁體中文** | [日本語](README_JA.md) | [한국어](README_KO.md) | [Deutsch](README_DE.md)

---

## 核心特性

- **一屏零捲動專業駕駛艙（`embodied-hub serve`）**：自適應多路 MJPEG 視訊牆（含本機 `pc_webcam` 第 4 視角）、Canvas HUD 疊加標註、步驟軌、遙測折線、黑盒子覆盤、通用日誌體檢，以及 **6 國語言即時無刷新切換**（EN / 簡中 / 繁中 / 日本語 / 한국어 / Deutsch）。
- **4 道工業級安全鎖**：觀摩/操控口令分離（預設唯讀）、全域互斥鎖（`409 Conflict`）、真機硬體預設鎖死、`E-STOP` 紅色按鈕與 `<5 ms` 急停關鍵詞硬直通（直接強斷模型連線並終止子程序樹）。
- **多引擎 AI 視覺語音大腦**：原生支援 **OpenAI**（GPT-4o / 4.1 + Whisper 語音，零額外 SDK）、**Google Gemini Live**（全雙工語音）與本地 **vLLM / Ollama / LM Studio**，內建 6 方向符號防反轉護欄與單步/累計限幅。
- **零阻塞遙測 SDK（`embodied_hub.telemetry`）**：容量=1 覆蓋信箱 + 指數退避熔斷器，主控制執行緒耗時 `<0.05 ms`。
- **透明 VLA 策略旁路（`embodied-hub tap`）**：純標準庫位元組級 WebSocket 中繼 + 零依賴純 Python `msgpack_numpy` 唯讀解包，零修改 OpenPI / WLA / LeRobot 業務程式碼即可即時監控。

## 10 秒零硬體快速體驗

```bash
git clone https://github.com/Jacksonzz/embodied-hub.git
cd embodied-hub
pip install -e ".[vision]"
embodied-hub serve --with-demo
```

打開瀏覽器造訪 **http://127.0.0.1:8788/**，頂欄右上角可一鍵切換為「繁體中文」，輸入終端機列印的一次性口令即可解鎖體驗。

## 啟用 OpenAI / 本地模型 / Gemini Live

```bash
# OpenAI（零額外 SDK）
export OPENAI_API_KEY="sk-..."
embodied-hub serve --with-demo --brain-provider openai

# 本地 Ollama / vLLM（免費離線）
embodied-hub serve --with-demo --brain-provider local_openai --local-brain-url http://127.0.0.1:11434/v1
```

更多進階設定、SDK 接入與安全規範請參考 [English README](../../README.md)、[BRAIN_PROVIDERS.md](../BRAIN_PROVIDERS.md) 與 [SECURITY.md](../../SECURITY.md)。

## 授權條款

[Apache License 2.0](../../LICENSE)
