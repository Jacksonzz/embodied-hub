# Embodied Hub · 로보틱스 & VLA 오픈소스 원격 미션 콕핏

**순수 Python 표준 라이브러리 기반(코어 의존성 0개) 로봇 원격 콕핏, `<0.05 ms` 논블로킹 텔레메트리 SDK, 멀티모달 AI 안전 감독 브레인(OpenAI / Gemini Live / 로컬 vLLM & Ollama), 그리고 무수정 투명 VLA 정책 모니터 탭.**

[English](../../README.md) | [简体中文](../../README_ZH.md) | [繁體中文](README_ZH_TW.md) | [日本語](README_JA.md) | **한국어** | [Deutsch](README_DE.md)

---

## 주요 기능

- **단일 화면 100vh 미션 콕핏 (`embodied-hub serve`)**
  - 다중 카메라 MJPEG 영상 월(`head` / `left_wrist` / `right_wrist` + 브라우저 `pc_webcam`) 및 정규화 Canvas HUD 오버레이.
  - 블랙박스 세션 리플레이, 오프라인 벤치마크 아레나, 범용 로봇 로그 진단기, 그리고 **6개 언어 실시간 UI 전환**(English / 简体中文 / 繁體中文 / 日本語 / 한국어 / Deutsch, 브라우저 언어 자동 감지).
- **4중 산업용 안전 잠금**
  1. **관람 전용 / 제어 모드 분리**: 기본은 읽기 전용이며 제어 API는 `X-Hub-Operator-Token` 인증이 필요합니다.
  2. **전역 상호 배제 잠금**: 한 번에 하나의 관리 작업만 실행(`409 Conflict`).
  3. **실제 하드웨어 기본 잠금**: 실기 스킬은 기본 비활성화되며 `--allow-real-hardware` 및 사전 확인이 필수입니다.
  4. **`<5 ms` 초고속 로컬 E-STOP**: 비상 정지 버튼 또는 키워드 입력 시 LLM을 우회하여 즉시 `control_delta.estop=true` 동결 및 하위 프로세스 트리 강제 종료.
- **멀티 프로바이더 AI 비전·음성 감독 브레인**
  - **OpenAI (`openai`)**: 추가 SDK 없이 `OPENAI_API_KEY`만으로 GPT-4o / 4.1 비전 스트리밍, 안전 가드레일 툴 호출, Whisper 음성 인식 지원.
  - **Google Gemini Live (`gemini_live`)**: 16kHz / 24kHz 전이중 실시간 음성 대화.
  - **로컬 vLLM / Ollama / LM Studio (`local_openai`)**: 프록시 우회 직결 + 순수 표준 라이브러리 VAD + 6축 방향 부호 반전 방지 가드.
- **제로 오버헤드 텔레메트리 SDK (`embodied_hub.telemetry`)**: 채널별 덮어쓰기 메일박스 + 지수 백오프 서킷 브레이커(`<0.05 ms` 제어 루프 무간섭).
- **투명 VLA 정책 탭 (`embodied-hub tap`)**: 순수 표준 라이브러리 WebSocket 릴레이 + 제로 의존성 순수 Python `msgpack_numpy` 디코더로 OpenPI / WLA 추론 스트림을 무수정 모니터링.

## 10초 퀵스타트 (하드웨어 불필요)

```bash
git clone https://github.com/Jacksonzz/embodied-hub.git
cd embodied-hub
pip install -e ".[vision]"

# 웹 콕핏 + 내장 3카메라 시뮬레이션 데모 동시 실행
embodied-hub serve --with-demo
```

브라우저에서 **http://127.0.0.1:8788/** 를 열면 한국어 UI가 자동 적용됩니다(우측 상단 언어 선택기로 언제든 전환 가능). 터미널에 출력된 일회용 운영자 토큰으로 잠금을 해제해 보세요.

## AI 비전·음성 브레인 활성화

```bash
# OpenAI (추가 SDK 불필요)
export OPENAI_API_KEY="sk-..."
embodied-hub serve --with-demo --brain-provider openai

# 로컬 Ollama / vLLM (무료 오프라인)
embodied-hub serve --with-demo \
  --brain-provider local_openai \
  --local-brain-url http://127.0.0.1:11434/v1
```

자세한 연동 가이드와 보안 정책은 [English README](../../README.md), [BRAIN_PROVIDERS.md](../BRAIN_PROVIDERS.md), [SECURITY.md](../../SECURITY.md)를 참고하세요.

## 라이선스

[Apache License 2.0](../../LICENSE)
