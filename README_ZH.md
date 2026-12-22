# Embodied Hub · 开源具身智能远程指挥舱

**纯 Python 零强依赖的具身智能远程指挥舱、`<0.05 ms` 防阻塞遥测推流 SDK、多模态 AI 语音视觉安全监督大脑（支持 OpenAI / Gemini Live / 本地 vLLM & Ollama），以及零侵入透明 VLA 策略旁路嗅探器。**

[![CI](https://github.com/Jacksonzz/embodied-hub/actions/workflows/ci.yml/badge.svg)](https://github.com/Jacksonzz/embodied-hub/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/embodied-hub.svg)](https://pypi.org/project/embodied-hub/)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB.svg)](pyproject.toml)
[![Dependencies](https://img.shields.io/badge/核心依赖-0_(纯标准库)-10b981.svg)](pyproject.toml)
[![Languages](https://img.shields.io/badge/多语言-EN_%7C_简中_%7C_繁中_%7C_日本語_%7C_한국어_%7C_DE-8b5cf6.svg)](README.md)

[English](README.md) | **简体中文** | [繁體中文](docs/i18n/README_ZH_TW.md) | [日本語](docs/i18n/README_JA.md) | [한국어](docs/i18n/README_KO.md) | [Deutsch](docs/i18n/README_DE.md)

---

<p align="center">
  <img src="docs/assets/bimanual_latte_pour.gif" alt="Embodied Hub 实时指挥舱 — 1:1 人形机器人异构双臂五指灵巧手咖啡拉花物理仿真" width="100%" />
</p>
<p align="center">
  <em>实时指挥舱运行 1:1 人形机器人异构双臂拉花物理仿真（左腕五指灵巧手端杯 + 右腕平行夹爪注液）：三路实时视觉 HUD 叠加、6 项遥测趋势卡、7 阶段进度轨与 &lt;5 ms 本地急停。（<a href="docs/assets/cockpit_bimanual_latte.jpg">查看 1440×900 高清原图</a>）</em>
</p>

---

## 为什么做 Embodied Hub？

把 VLA（视觉-语言-动作）模型、MuJoCo 仿真或双臂操作流水线部署到真实机器人上时，开发者常常面临四个工程痛点：

1. **实时控制环绝不能被监控拖卡**：50–500 Hz 的控制线程里发送调试图像或日志，一旦网络抖动就会引发严重超时或抖动。
2. **大模型监督必须有确定性物理护栏**：模型幻觉、左右方向符号反转或误触真机动作，可能导致设备碰撞损坏。
3. **不想为了看画面去改 VLA 推理代码**：监测 OpenPI / WLA / LeRobot 等 WebSocket + MsgPack 推理流应当做到零侵入、零协议修改。
4. **拒绝沉重部署税**：实验室工控机与 Jetson 边缘板不需要 Docker、Node.js 构建链或上百个第三方依赖，需要 1 秒即起的纯轻量底座。

**Embodied Hub** 将这四项核心能力融为一体，核心运行零第三方强依赖。

## 核心能力一览

- **一屏零滚动专业驾驶舱（`embodied-hub serve`）**
  - 自适应多路 MJPEG 视频墙（`head`、`left_wrist`、`right_wrist`，外加浏览器 `pc_webcam` 第 4 视角），支持实时 HUD 叠加框/瞄准点/微调箭头。
  - 动态步骤胶囊轨、6 列遥测指标卡与趋势图、诊断快照高清灯箱、黑匣子磁盘回放、历史评测回放与内建通用日志体检器。
  - 支持深空暗黑 / 实验室浅色主题、「调试模式 / 大屏展示」切换，以及 **6 国语言实时无刷新 Web 界面切换**（English / 简体中文 / 繁體中文 / 日本語 / 한국어 / Deutsch，自动适配浏览器语言）。
- **4 把工业级安全锁**
  1. **观摩 / 操控分离（默认只读）**：未解锁观摩者仅可查看视频与数据，所有启动任务、控制摄像头、语音大脑和急停均需 `X-Hub-Operator-Token`。
  2. **全局任务互斥锁**：同一时刻只允许运行 1 个受控任务（冲突返回 `409 Conflict`）。
  3. **真机硬件默认锁死**：标记 `requires_real_hardware: true` 的技能默认禁用，必须显式启用并携带 `--allow-real-hardware` 与预检二次确认才可放行。
  4. **`<5 ms` 紧急停止 E-STOP**：顶栏红色急停按钮或语音/文本急停词（`急停 / 立刻停 / 别动 / estop / emergency stop`）直接绕过大模型，毫秒级冻结 `control_delta.estop=true`、切断播音并强杀整棵子进程树。
- **多引擎 AI 语音视觉监督大脑（支持热切换与自动降级）**
  - **OpenAI (`openai`)**：零额外 SDK，纯标准库原生支持 `gpt-4o-mini` / `gpt-4o` / `gpt-4.1` 视觉 SSE 流式推理、结构化安全工具调用，以及 Whisper（`/v1/audio/transcriptions`）语音控制。
  - **Google Gemini Live (`gemini_live`)**：16kHz / 24kHz 全双工原生实时语音对话与随时打断。
  - **本地 OpenAI 兼容视觉模型 (`local_openai`)**：直连本机或局域网 **vLLM / Ollama / LM Studio**（显式绕过代理防内网超时），内置纯标准库 16kHz 能量 VAD + 可选本地 ASR。
  - **确定性护栏**：`control_delta` 单步/累计双重硬限幅、6 方向符号防反转兜底（防模型把“左移”输出成右移）、本地小模型严禁触发真机技能。
- **超轻量防阻塞遥测 SDK（`embodied_hub.telemetry`）**
  - 按通道容量=1 覆盖式信箱 + 有界事件队列 + 指数退避熔断器（Circuit Breaker）。
  - 主控制线程调用耗时 `<0.05 ms`，中控台断网或宕机时永不抛异常、不堆积内存、不拖慢控制频率。
- **透明 VLA 策略旁路嗅探器（`embodied-hub tap`）**
  - 纯标准库 `asyncio` 字节级无损 WebSocket 中继 + 零依赖纯 Python `msgpack` / `msgpack_numpy` 只读解包器（拒绝不安全的 `object` 反序列化）。
  - 先原样转发再异步旁路提取三路相机画面、指令、状态、动作块与推理 RTT 抄送到指挥舱，零修改业务代码。

## 10 秒零硬件快速体验

```bash
git clone https://github.com/Jacksonzz/embodied-hub.git
cd embodied-hub

# 核心运行 0 第三方依赖；附加 [vision] (Pillow) 可在演示模式渲染高清三视角模拟画面
pip install -e ".[vision]"

# 一键同时拉起指挥舱服务与内置三视角零硬件仿真演示
embodied-hub serve --with-demo
```

浏览器打开 **http://127.0.0.1:8788/**，输入终端打印的一次性演示口令解锁「操控模式」，即可体验三视角实时画面、右侧实时微调按钮（`←左5`、`↑高5`、`倾-3°`）、故障演练快照以及红色 E-STOP 急停。

## 启用 AI 视觉语音大脑

### 方式 1：OpenAI 官方 API（零额外 SDK）

```bash
export OPENAI_API_KEY="sk-..."
# 可选：指定 OpenAI 兼容网关地址
# export OPENAI_BASE_URL="https://api.openai.com/v1"

embodied-hub serve --with-demo --brain-provider openai
```

### 方式 2：本地 Ollama / vLLM（免费离线）

```bash
embodied-hub serve --with-demo \
  --brain-provider local_openai \
  --local-brain-url http://127.0.0.1:11434/v1
```

### 方式 3：Google Gemini Live（原生全双工语音）

```bash
pip install -e ".[vision,gemini]"
export GEMINI_API_KEY="..."
embodied-hub serve --with-demo --brain-provider gemini_live
```

更多运行中热切换、端点探活、本地 ASR 与自动降级策略说明见 [docs/BRAIN_PROVIDERS.md](docs/BRAIN_PROVIDERS.md)。

## 10 行代码接入你自己的机器人 / 仿真脚本

```python
from embodied_hub.telemetry import LiveTelemetryClient

with LiveTelemetryClient("http://127.0.0.1:8788", source="my_robot") as hub:
    hub.start_session("双臂抓放演练", steps=[{"id": "s1", "label": "目标定位"}])
    hub.push_step("s1", "running")
    hub.push_frame(frame_bgr, channel="head", fps=15.0)
    hub.push_metric([{"key": "err_mm", "label": "视觉残差", "value": 1.8, "unit": "mm"}])
    hub.push_step("s1", "done")
```

完整可运行范例见 [examples/custom_robot_telemetry.py](examples/custom_robot_telemetry.py)。

## 零侵入监测 VLA 策略推理流（`embodied-hub tap`）

```bash
# 监听 :8601 透明中继至上游 ws://127.0.0.1:8600，同时异步抄送画面与 RTT 到 :8788
embodied-hub tap \
  --listen-port 8601 \
  --upstream-url ws://127.0.0.1:8600 \
  --monitor-url http://127.0.0.1:8788
```

## 运行测试与离线门禁

```bash
# 协议、编解码与安全护栏离线自检
embodied-hub check --offline

# 完整单元测试（覆盖安全锁、OpenAI/Gemini/本地大脑、遥测 SDK、透明旁路与脱敏门禁）
python -m unittest discover -s tests -p "test_*.py" -v
```

## 物理安全免责声明

软件急停与 AI 安全护栏仅作为辅助保护层，**在操作任何实体机器人时绝不可替代物理硬件急停开关**。详见 [SECURITY.md](SECURITY.md)。

## 开源协议

本项目基于 [Apache License 2.0](LICENSE) 开源。
