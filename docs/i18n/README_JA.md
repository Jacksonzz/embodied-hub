# Embodied Hub · ロボティクス & VLA 向けオープンソース遠隔ミッションコックピット

**Python 標準ライブラリのみ（コア依存ゼロ）で動作するロボット遠隔コックピット、`<0.05 ms` ノンブロッキング・テレメトリ SDK、マルチモーダル AI 安全監督ブレイン（OpenAI / Gemini Live / ローカル vLLM & Ollama 対応）、および透過的 VLA ポリシー監視タップ。**

[English](../../README.md) | [简体中文](../../README_ZH.md) | [繁體中文](README_ZH_TW.md) | **日本語** | [한국어](README_KO.md) | [Deutsch](README_DE.md)

---

## 主な特長

- **1画面ゼロスクロール・ミッションコックピット（`embodied-hub serve`）**
  - マルチカメラ MJPEG 映像ウォール（`head` / `left_wrist` / `right_wrist` + ブラウザ `pc_webcam`）と正規化 Canvas HUD オーバーレイ。
  - ブラックボックス履歴再生、評価アリーナ再生、汎用ロボットログ診断、および **6言語リアルタイム UI 切替**（English / 简体中文 / 繁體中文 / 日本語 / 한국어 / Deutsch、ブラウザ言語自動認識）。
- **4重の産業レベル安全ロック**
  1. **閲覧専用 / 操作モード分離**：デフォルトは閲覧専用。制御操作には `X-Hub-Operator-Token` が必須。
  2. **グローバル排他ロック**：同時実行タスクは最大1つ（競合時は `409 Conflict`）。
  3. **実機ハードウェア既定ロック**：実機スキルは既定無効で、`--allow-real-hardware` と事前確認が必要。
  4. **`<5 ms` 高速ローカル E-STOP**：赤い緊急停止ボタンまたは緊急停止キーワードで LLM を経由せず即座に `control_delta.estop=true` 凍結＋子プロセスツリーを強制終了。
- **マルチプロバイダー AI 視覚・音声スーパーバイザー**
  - **OpenAI (`openai`)**：追加 SDK 不要。`OPENAI_API_KEY` のみで GPT-4o / 4.1 視覚ストリーミング、安全なツール呼び出し、Whisper 音声認識（`/v1/audio/transcriptions`）に対応。
  - **Google Gemini Live (`gemini_live`)**：16kHz / 24kHz 全二重ネイティブ音声対話。
  - **ローカル vLLM / Ollama / LM Studio (`local_openai`)**：プロキシ迂回直結 + 標準ライブラリ VAD + 6軸方向符号ガードレール。
- **ゼロ負荷テレメトリ SDK（`embodied_hub.telemetry`）**
  - チャンネル別上書きメールボックス（容量1）と指数バックオフ・サーキットブレーカーにより、50–500 Hz 制御ループを `<0.05 ms` で邪魔しません。
- **透過的 VLA ポリシータップ（`embodied-hub tap`）**
  - 標準ライブラリ `asyncio` によるバイト完全透過 WebSocket 中継＋依存ゼロの純 Python `msgpack_numpy` デコーダ。OpenPI / WLA 等の既存コードを変更せずに映像・アクション・RTT を可視化します。

## 10秒クイックスタート（実機不要）

```bash
git clone https://github.com/Jacksonzz/embodied-hub.git
cd embodied-hub
pip install -e ".[vision]"

# コックピット + 3視点シミュレーションデモを一括起動
embodied-hub serve --with-demo
```

ブラウザで **http://127.0.0.1:8788/** を開くと日本語 UI で表示されます（右上セレクタでいつでも切替可能）。端末に表示されたワンタイム操作トークンでロック解除し、微調整ボタンや障害演習、E-STOP を試せます。

## AI 視覚・音声ブレインの有効化

```bash
# OpenAI（追加 SDK 不要）
export OPENAI_API_KEY="sk-..."
embodied-hub serve --with-demo --brain-provider openai

# ローカル Ollama / vLLM（無料・オフライン）
embodied-hub serve --with-demo \
  --brain-provider local_openai \
  --local-brain-url http://127.0.0.1:11434/v1
```

## 既存ロボットスクリプトへの組込み（10行）

```python
from embodied_hub.telemetry import LiveTelemetryClient

with LiveTelemetryClient("http://127.0.0.1:8788", source="my_robot") as hub:
    hub.start_session("Pick & Place", steps=[{"id": "s1", "label": "Grasp"}])
    hub.push_frame(frame_bgr, channel="head", fps=15.0)
    hub.push_metric([{"key": "err_mm", "label": "Residual", "value": 1.8, "unit": "mm"}])
```

詳細は [English README](../../README.md)、[BRAIN_PROVIDERS.md](../BRAIN_PROVIDERS.md)、[SECURITY.md](../../SECURITY.md) をご覧ください。

## ライセンス

[Apache License 2.0](../../LICENSE)
