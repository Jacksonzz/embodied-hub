/* ============================================================================
   Embodied Hub · 100vh 零滚动具身智能远程指挥舱 + 本机摄像头 + 多模态 AI 语音大脑
   纯数据驱动 · 零业务硬编码 · 零外部 CDN
   ============================================================================ */
(() => {
  "use strict";

  const STORAGE_THEME = "embodied_hub_theme";
  const STORAGE_MODE = "embodied_hub_mode";
  const STORAGE_TOKEN = "embodied_hub_operator_token";
  const tr = (key, fallback) => (window.HubI18n ? window.HubI18n.t(key, fallback) : fallback);

  const ICON_MOON = '<svg viewBox="0 0 20 20" width="13" height="13" fill="none" stroke="currentColor" stroke-width="1.7"><path d="M16.5 11.8A6.8 6.8 0 0 1 8.2 3.5a6.8 6.8 0 1 0 8.3 8.3Z"/></svg>';
  const ICON_SUN = '<svg viewBox="0 0 20 20" width="13" height="13" fill="none" stroke="currentColor" stroke-width="1.7"><circle cx="10" cy="10" r="3.4"/><path d="M10 2.5v2M10 15.5v2M2.5 10h2M15.5 10h2M4.7 4.7l1.4 1.4M13.9 13.9l1.4 1.4M15.3 4.7l-1.4 1.4M6.1 13.9l-1.4 1.4"/></svg>';
  const ICON_LOCK = '<svg viewBox="0 0 20 20" width="13" height="13" fill="none" stroke="currentColor" stroke-width="1.7"><rect x="4" y="9" width="12" height="8" rx="2"/><path d="M7 9V6.5a3 3 0 0 1 6 0V9"/></svg>';
  const ICON_UNLOCK = '<svg viewBox="0 0 20 20" width="13" height="13" fill="none" stroke="currentColor" stroke-width="1.7"><rect x="4" y="9" width="12" height="8" rx="2"/><path d="M7 9V6.5a3 3 0 0 1 5.6-1.4"/></svg>';

  const STEP_STATUS_TEXT = {
    pending: "待执行",
    running: "执行中",
    done: "已完成",
    warn: "告警",
    error: "异常",
    skipped: "已跳过",
  };

  const LEVEL_TEXT = {
    info: "信息",
    ok: "正常",
    warn: "告警 WARN",
    error: "故障 ERROR",
    estop: "紧急停止 E-STOP",
  };

  const CHANNEL_ORDER = {
    head: 0,
    cam_high: 0,
    left_wrist: 1,
    cam_left_wrist: 1,
    right_wrist: 2,
    cam_right_wrist: 2,
    cup_roi: 3,
    pc_webcam: 4,
  };

  // ==========================================================================
  // 全局应用状态
  // ==========================================================================
  const app = {
    theme: "dark",
    mode: "debug",
    activeView: "live",
    activeRailTab: "command", // 默认首屏直出「技能调度 + AI 大脑」同屏指挥台
    brainExpanded: false,
    operatorAuthEnabled: true,
    operatorToken: "",
    unlocked: false,

    // 实时遥测状态
    liveState: null,
    channels: [],
    channelTiles: new Map(),
    focusedChannel: null,
    hudEnabled: true,
    sseEverConnected: false,
    pendingStreamRefresh: false,
    selectedSnapshotId: null,
    lastLatestSnapshotId: null,
    unseenSnapshots: false,
    dismissedFaultKey: null,
    dismissedEstopKey: null,
    eventFilter: "all",

    // 技能注册表与调度器
    skills: [],
    skillDrafts: {},
    skillParamsOpen: {},
    scheduler: { running_job: null, locked: false, estop_active: false },

    // Live 视觉大脑状态
    brain: {
      available: true,
      running: false,
      provider: "gemini_live",
      configured_provider: "gemini_live",
      supported_providers: ["gemini_live", "local_ov25_openai", "local_ov25_streaming", "auto"],
      local_endpoint: null,
      local_asr_endpoint: null,
      local_endpoint_configured: false,
      asr_configured: false,
      voice_supported: true,
      needs_browser_tts: false,
      fallback_active: false,
      fallback_reason: null,
      vad: null,
      model: "gemini-3.8-live",
      channel: "head",
      api_key_configured: true,
      latencies: {},
      recent_actions: [],
      recent_transcripts: [],
    },

    // 实时闭环微调偏置状态（与 AI 大脑 & 仿真器/机器人同步）
    controlDelta: {
      seq: 0,
      dx_mm: 0,
      dy_mm: 0,
      dz_mm: 0,
      delta_deg: 0,
      phase_override: null,
      estop: false,
      last_source: null,
      last_reason: "",
    },
    deltaFlashTimer: null,

    // 本机摄像头推流状态（默认关闭）
    webcam: {
      active: false,
      stream: null,
      videoEl: null,
      canvasEl: null,
      timer: null,
      inFlight: false,
      deviceId: "",
    },

    // 双向实时语音状态（16kHz 上行 + 24kHz 下行）
    voice: {
      speakerEnabled: true,
      playCtx: null,
      nextPlayTime: 0,
      activeSources: new Set(),
      lastSpokenSeq: null,

      micMode: "off", // off | continuous | ptt
      micStream: null,
      micCtx: null,
      micSource: null,
      micProcessor: null,
      micSink: null,
      pcmQueue: [],
      pcmSampleCount: 0,
      sendChain: Promise.resolve(),
    },

    // SSE 状态
    sse: null,
    sseReconnectTimer: null,
    sseRetryDelay: 1200,
    sseConnected: false,

    // 黑匣子 / 历史擂台 / 灯箱
    blackboxSessions: [],
    selectedBlackboxId: null,
    blackboxDetail: null,
    arenaData: null,
    arenaRunIdx: 0,
    arenaFrameIdx: 0,
    arenaTimer: null,
    lightboxItems: [],
    lightboxIdx: 0,
  };

  const $ = (id) => document.getElementById(id);

  // ==========================================================================
  // 基础工具函数
  // ==========================================================================
  function escapeHtml(value) {
    return String(value ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function stripCircledPrefix(label) {
    return String(label || "").replace(/^[①②③④⑤⑥⑦⑧⑨⑩]\s*/, "");
  }

  function formatTime(ts) {
    if (ts == null || ts === "") return "";
    if (typeof ts === "string") {
      const m = ts.match(/(\d{2}:\d{2}:\d{2})/);
      return m ? m[1] : ts.slice(0, 19);
    }
    const ms = ts > 1e12 ? ts : ts * 1000;
    const d = new Date(ms);
    if (Number.isNaN(d.getTime())) return "";
    return d.toTimeString().slice(0, 8);
  }

  function formatDateTime(ts) {
    if (ts == null || ts === "") return "—";
    if (typeof ts === "string") return ts.replace("T", " ").slice(0, 19);
    const ms = ts > 1e12 ? ts : ts * 1000;
    const d = new Date(ms);
    if (Number.isNaN(d.getTime())) return "—";
    const pad = (n) => String(n).padStart(2, "0");
    return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
  }

  function formatNumber(val) {
    if (val === null || val === undefined || val === "") return "—";
    if (typeof val === "number") {
      if (!Number.isFinite(val)) return "—";
      if (Number.isInteger(val)) return String(val);
      return Math.abs(val) >= 100 ? val.toFixed(1) : val.toFixed(2);
    }
    return String(val);
  }

  function showToast(message, type = "info", duration = 3400) {
    const stack = $("toast-stack");
    if (!stack) return;
    const el = document.createElement("div");
    el.className = "toast-item";
    el.dataset.type = type;
    el.textContent = message;
    stack.appendChild(el);
    window.setTimeout(() => {
      el.style.opacity = "0";
      el.style.transform = "translateY(8px)";
      el.style.transition = "all 180ms ease";
      window.setTimeout(() => el.remove(), 200);
    }, duration);
  }

  async function apiFetch(url, options = {}) {
    const headers = Object.assign({}, options.headers || {});
    if (app.operatorToken && !headers["X-Hub-Operator-Token"]) {
      headers["X-Hub-Operator-Token"] = app.operatorToken;
    }
    const body = options.body;
    const isRaw =
      body instanceof Blob ||
      body instanceof ArrayBuffer ||
      ArrayBuffer.isView(body) ||
      body instanceof FormData ||
      typeof body === "string";
    if (body && typeof body === "object" && !isRaw) {
      headers["Content-Type"] = "application/json";
      options = Object.assign({}, options, { body: JSON.stringify(body) });
    }
    const resp = await fetch(url, Object.assign({}, options, { headers }));
    const text = await resp.text();
    let data = {};
    if (text) {
      try {
        data = JSON.parse(text);
      } catch (_) {
        data = { raw: text };
      }
    }
    if (!resp.ok) {
      const err = new Error(data.error || data.detail || data.message || `请求失败 (${resp.status})`);
      err.status = resp.status;
      err.data = data;
      throw err;
    }
    return data;
  }

  // ==========================================================================
  // 主题、模式、导航与侧栏 Tab 控制
  // ==========================================================================
  function applyTheme(theme) {
    app.theme = theme === "light" ? "light" : "dark";
    document.documentElement.dataset.theme = app.theme;
    try { localStorage.setItem(STORAGE_THEME, app.theme); } catch (_) {}
    $("theme-icon").innerHTML = app.theme === "dark" ? ICON_MOON : ICON_SUN;
    $("theme-label").textContent = app.theme === "dark" ? tr("theme_dark", "Dark") : tr("theme_light", "Light");
    redrawAllCanvases();
  }

  function applyMode(mode) {
    app.mode = mode === "present" ? "present" : "debug";
    document.documentElement.dataset.mode = app.mode;
    try { localStorage.setItem(STORAGE_MODE, app.mode); } catch (_) {}
    $("btn-mode-debug").classList.toggle("is-active", app.mode === "debug");
    $("btn-mode-present").classList.toggle("is-active", app.mode === "present");
    if (app.mode === "present" && app.activeView !== "live") {
      switchView("live");
    }
    renderBrainState();
    window.requestAnimationFrame(() => redrawAllCanvases());
  }

  function switchRailTab(tabName) {
    const normalized = (tabName === "brain" || tabName === "skills") ? "command" : tabName;
    app.activeRailTab = normalized;
    document.querySelectorAll(".rail-tab").forEach((btn) => {
      const active = btn.dataset.railTab === normalized;
      btn.classList.toggle("is-active", active);
      btn.setAttribute("aria-selected", active ? "true" : "false");
    });
    document.querySelectorAll(".rail-pane").forEach((pane) => {
      pane.classList.toggle("is-active", pane.dataset.railPane === normalized);
    });
    if (normalized === "snapshots") {
      app.unseenSnapshots = false;
      $("rail-badge-snaps").classList.remove("has-new");
    }
  }

  function updateLockUi() {
    const unlocked = !app.operatorAuthEnabled || app.unlocked;
    const lockBtn = $("btn-lock-status");
    lockBtn.dataset.locked = unlocked ? "false" : "true";
    $("lock-icon").innerHTML = unlocked ? ICON_UNLOCK : ICON_LOCK;
    $("lock-label").textContent = !app.operatorAuthEnabled
      ? tr("lock_unlocked", "Operator")
      : (app.unlocked ? tr("lock_unlocked", "Operator") : tr("lock_readonly", "Read-Only"));
    $("skills-readonly-banner").hidden = unlocked;
    renderSkills();
    renderBrainState();
    renderControlDelta(false);
  }

  function pauseBackgroundVideos() {
    document.querySelectorAll("video").forEach((el) => {
      try {
        if (!el.paused) el.pause();
      } catch (_) {}
    });
  }

  function switchView(viewName) {
    const prevView = app.activeView;
    if (prevView !== viewName && prevView !== "live") {
      pauseBackgroundVideos();
    }
    app.activeView = viewName;
    document.querySelectorAll(".nav-tab").forEach((btn) => {
      const active = btn.dataset.view === viewName;
      btn.classList.toggle("is-active", active);
      btn.setAttribute("aria-selected", active ? "true" : "false");
    });
    document.querySelectorAll(".view-section").forEach((sec) => {
      sec.classList.toggle("is-active", sec.dataset.viewPanel === viewName);
    });
    if (viewName === "blackbox") loadBlackboxSessions();
    if (viewName === "arena") loadArenaRuns();
    if (viewName === "logs") loadLogFiles();
    if (viewName === "live") {
      ensureVideoTilesHealthy("switch_view");
      window.requestAnimationFrame(() => redrawAllCanvases());
    }
  }

  function openModal(id) {
    const el = $(id);
    if (!el) return;
    el.hidden = false;
    const input = el.querySelector("input");
    if (input) window.setTimeout(() => input.focus(), 30);
  }

  function closeModal(id) {
    const el = $(id);
    if (el) el.hidden = true;
  }

  // ==========================================================================
  // 本机摄像头第 4 视角推流引擎（默认关闭 · 支持内置与外接 USB 切换）
  // ==========================================================================
  async function enumerateWebcamDevices() {
    const sel = $("webcam-device-select");
    if (!sel || !navigator.mediaDevices || !navigator.mediaDevices.enumerateDevices) return;
    try {
      const devices = await navigator.mediaDevices.enumerateDevices();
      const cams = devices.filter((d) => d.kind === "videoinput");
      if (!cams.length) return;
      const prev = app.webcam.deviceId || sel.value;
      sel.innerHTML = cams
        .map((d, idx) => {
          const label = d.label ? d.label : `本机/USB 摄像头 #${idx + 1}`;
          return `<option value="${escapeHtml(d.deviceId)}">📷 ${escapeHtml(label)}</option>`;
        })
        .join("");
      if (prev && cams.some((c) => c.deviceId === prev)) {
        sel.value = prev;
      } else {
        app.webcam.deviceId = cams[0].deviceId || "";
      }
    } catch (_) {
      // 无头环境或未授权前静默保持默认选项
    }
  }

  function updateWebcamUi() {
    const btn = $("btn-webcam-toggle");
    if (!btn) return;
    btn.dataset.active = app.webcam.active ? "true" : "false";
    btn.textContent = app.webcam.active ? tr("btn_webcam_off", "Stop Webcam") : tr("btn_webcam_on", "Enable Webcam");
  }

  async function startLocalWebcam() {
    const unlocked = !app.operatorAuthEnabled || app.unlocked;
    if (!unlocked) {
      showToast("开启本机摄像头推流需先解锁操控口令", "warn");
      openModal("modal-unlock");
      return;
    }
    if (!navigator.mediaDevices || !navigator.mediaDevices.getUserMedia) {
      showToast("当前浏览器非安全上下文（需 localhost 或 HTTPS）无法调用本地摄像头", "warn", 4500);
      return;
    }

    const deviceId = $("webcam-device-select")?.value || app.webcam.deviceId || "";
    const videoConstraint = deviceId
      ? { deviceId: { exact: deviceId }, width: { ideal: 640 }, height: { ideal: 480 } }
      : { width: { ideal: 640 }, height: { ideal: 480 } };

    try {
      const stream = await navigator.mediaDevices.getUserMedia({ video: videoConstraint, audio: false });
      const video = document.createElement("video");
      video.muted = true;
      video.playsInline = true;
      video.srcObject = stream;
      await video.play();

      app.webcam.stream = stream;
      app.webcam.videoEl = video;
      app.webcam.canvasEl = document.createElement("canvas");
      app.webcam.active = true;
      app.webcam.inFlight = false;
      app.webcam.deviceId = deviceId;
      updateWebcamUi();

      // 拿到权限后刷新设备下拉，展示外接 USB 摄像头真实硬件名
      enumerateWebcamDevices();

      const pushOnce = () => {
        if (!app.webcam.active || app.webcam.inFlight) return;
        const v = app.webcam.videoEl;
        const c = app.webcam.canvasEl;
        if (!v || !c || !v.videoWidth || !v.videoHeight) return;
        const maxW = 640;
        const scale = v.videoWidth > maxW ? maxW / v.videoWidth : 1;
        const w = Math.max(16, Math.round(v.videoWidth * scale));
        const h = Math.max(16, Math.round(v.videoHeight * scale));
        if (c.width !== w || c.height !== h) {
          c.width = w;
          c.height = h;
        }
        const ctx = c.getContext("2d");
        if (!ctx) return;
        ctx.drawImage(v, 0, 0, w, h);
        app.webcam.inFlight = true;
        c.toBlob(
          async (blob) => {
            try {
              if (!blob || !app.webcam.active) return;
              const headers = { "Content-Type": "image/jpeg" };
              if (app.operatorToken) headers["X-Hub-Operator-Token"] = app.operatorToken;
              await fetch("/api/live/frame?channel=pc_webcam&fps=5", {
                method: "POST",
                headers,
                body: blob,
              });
            } catch (_) {
              // 网络波动时静默跳过当前帧
            } finally {
              app.webcam.inFlight = false;
            }
          },
          "image/jpeg",
          0.78
        );
      };

      pushOnce();
      app.webcam.timer = window.setInterval(pushOnce, 200);
      showToast("本机摄像头已接入第 4 视角 (pc_webcam · 5fps)", "ok");
    } catch (err) {
      stopLocalWebcam(false);
      showToast(`无法打开摄像头：${err.message || err.name}`, "error");
    }
  }

  async function stopLocalWebcam(notifyBackend = true) {
    if (app.webcam.timer) {
      window.clearInterval(app.webcam.timer);
      app.webcam.timer = null;
    }
    if (app.webcam.stream) {
      app.webcam.stream.getTracks().forEach((t) => {
        try { t.stop(); } catch (_) {}
      });
      app.webcam.stream = null;
    }
    if (app.webcam.videoEl) {
      try { app.webcam.videoEl.srcObject = null; } catch (_) {}
      app.webcam.videoEl = null;
    }
    const wasActive = app.webcam.active;
    app.webcam.active = false;
    app.webcam.inFlight = false;
    updateWebcamUi();

    if (notifyBackend && wasActive) {
      try {
        await apiFetch("/api/live/channel/close?channel=pc_webcam", {
          method: "POST",
          body: { channel: "pc_webcam" },
        });
        showToast("已关闭本机摄像头并移除 pc_webcam 画面", "info");
      } catch (_) {
        // 静默容错
      }
    }
  }

  // ==========================================================================
  // AI 大脑双向实时语音引擎（24kHz 下行播放队列 + 16kHz 上行重采样）
  // ==========================================================================
  function ensurePlayContext() {
    const Ctx = window.AudioContext || window.webkitAudioContext;
    if (!Ctx) return null;
    if (!app.voice.playCtx) {
      app.voice.playCtx = new Ctx();
    }
    if (app.voice.playCtx.state === "suspended") {
      app.voice.playCtx.resume().catch(() => {});
    }
    return app.voice.playCtx;
  }

  function decodeBase64ToInt16(b64) {
    const bin = window.atob(b64);
    const len = bin.length - (bin.length % 2);
    const bytes = new Uint8Array(len);
    for (let i = 0; i < len; i++) {
      bytes[i] = bin.charCodeAt(i);
    }
    return new Int16Array(bytes.buffer);
  }

  function enqueueBrainAudioChunk(payload) {
    if (!app.voice.speakerEnabled || !payload || !payload.pcm_b64) return;
    const ctx = ensurePlayContext();
    if (!ctx) return;
    try {
      const int16 = decodeBase64ToInt16(payload.pcm_b64);
      if (!int16.length) return;
      const sampleRate = Number(payload.sample_rate) || 24000;
      const buf = ctx.createBuffer(1, int16.length, sampleRate);
      const chData = buf.getChannelData(0);
      for (let i = 0; i < int16.length; i++) {
        chData[i] = int16[i] / 32768.0;
      }

      const src = ctx.createBufferSource();
      src.buffer = buf;
      src.connect(ctx.destination);

      const now = ctx.currentTime;
      const startAt = Math.max(now + 0.02, app.voice.nextPlayTime || 0);
      app.voice.nextPlayTime = startAt + buf.duration;
      app.voice.activeSources.add(src);
      src.onended = () => {
        app.voice.activeSources.delete(src);
      };
      src.start(startAt);
    } catch (_) {
      // 忽略异常片段防止阻塞主界面
    }
  }

  function cancelBrowserTts() {
    try {
      if (window.speechSynthesis && typeof window.speechSynthesis.cancel === "function") {
        window.speechSynthesis.cancel();
      }
    } catch (_) {}
  }

  function speakChineseTts(text) {
    const clean = String(text || "").trim();
    if (!clean || !app.voice.speakerEnabled) return;
    try {
      if (!window.speechSynthesis || typeof window.SpeechSynthesisUtterance !== "function") return;
      const utter = new window.SpeechSynthesisUtterance(clean);
      utter.lang = "zh-CN";
      utter.rate = 1.15;
      const voices = typeof window.speechSynthesis.getVoices === "function" ? window.speechSynthesis.getVoices() : [];
      const zhVoice = voices.find((v) => /zh[-_]CN/i.test(v.lang || "")) || voices.find((v) => /^zh/i.test(v.lang || ""));
      if (zhVoice) utter.voice = zhVoice;
      window.speechSynthesis.speak(utter);
    } catch (_) {}
  }

  function syncBrowserTtsTranscripts(b) {
    const transcripts = Array.isArray(b?.recent_transcripts) ? b.recent_transcripts : [];
    const assistantSeqItems = transcripts
      .filter((t) => t && typeof t === "object" && t.role === "assistant" && typeof t.seq === "number" && Number.isFinite(t.seq))
      .sort((a, c) => a.seq - c.seq);

    // 首次加载记录 baseline seq，绝不误读历史旧句
    if (app.voice.lastSpokenSeq === null) {
      app.voice.lastSpokenSeq = assistantSeqItems.length ? assistantSeqItems[assistantSeqItems.length - 1].seq : 0;
      return;
    }

    const fresh = assistantSeqItems.filter((t) => t.seq > app.voice.lastSpokenSeq);
    if (!fresh.length) return;
    app.voice.lastSpokenSeq = fresh[fresh.length - 1].seq;

    if (b?.needs_browser_tts === true && app.voice.speakerEnabled) {
      fresh.forEach((entry) => {
        if (entry.text) speakChineseTts(entry.text);
      });
    }
  }

  function clearBrainAudioQueue() {
    for (const src of app.voice.activeSources) {
      try { src.stop(0); } catch (_) {}
      try { src.disconnect(); } catch (_) {}
    }
    app.voice.activeSources.clear();
    app.voice.nextPlayTime = 0;
    cancelBrowserTts();
  }

  function downsampleTo16kInt16(float32Input, inputRate) {
    const targetRate = 16000;
    if (inputRate === targetRate) {
      const out = new Int16Array(float32Input.length);
      for (let i = 0; i < float32Input.length; i++) {
        const s = Math.max(-1, Math.min(1, float32Input[i]));
        out[i] = s < 0 ? s * 32768 : s * 32767;
      }
      return out;
    }
    const ratio = inputRate / targetRate;
    const outLen = Math.max(1, Math.floor(float32Input.length / ratio));
    const out = new Int16Array(outLen);
    for (let i = 0; i < outLen; i++) {
      const pos = i * ratio;
      const idx = Math.floor(pos);
      const frac = pos - idx;
      const s0 = float32Input[idx] || 0;
      const s1 = float32Input[Math.min(idx + 1, float32Input.length - 1)] || s0;
      const sample = Math.max(-1, Math.min(1, s0 + (s1 - s0) * frac));
      out[i] = sample < 0 ? sample * 32768 : sample * 32767;
    }
    return out;
  }

  function queuePcmPost(int16Chunk, isEnd = false) {
    const url = isEnd ? "/api/brain/audio?end=1" : "/api/brain/audio";
    const body = int16Chunk && int16Chunk.byteLength ? new Uint8Array(int16Chunk.buffer, int16Chunk.byteOffset, int16Chunk.byteLength) : new Uint8Array(0);
    app.voice.sendChain = app.voice.sendChain
      .then(async () => {
        const headers = { "Content-Type": "application/octet-stream" };
        if (app.operatorToken) headers["X-Hub-Operator-Token"] = app.operatorToken;
        const resp = await fetch(url, { method: "POST", headers, body });
        if (!resp.ok) {
          if (resp.status === 501) {
            let msg = "当前引擎未配置 ASR 语音转写端点，暂不支持语音输入";
            try {
              const errData = await resp.json();
              if (errData?.error) msg = errData.error;
            } catch (_) {}
            showToast(msg, "warn", 4600);
            stopMicCapture(false);
          } else if (resp.status === 409) {
            stopMicCapture(false);
          }
        }
      })
      .catch(() => {});
  }

  function flushMicPcmBuffer(isEnd = false) {
    const chunks = app.voice.pcmQueue;
    const total = app.voice.pcmSampleCount;
    app.voice.pcmQueue = [];
    app.voice.pcmSampleCount = 0;
    if (total === 0) {
      if (isEnd) queuePcmPost(null, true);
      return;
    }
    const merged = new Int16Array(total);
    let offset = 0;
    for (const c of chunks) {
      merged.set(c, offset);
      offset += c.length;
    }
    queuePcmPost(merged, isEnd);
  }

  function updateVoiceUi() {
    const running = Boolean(app.brain?.running);
    const unlocked = !app.operatorAuthEnabled || app.unlocked;
    const voiceSupported = app.brain?.voice_supported !== false;
    const canMic = running && unlocked && voiceSupported;

    const toggleBtn = $("btn-mic-toggle");
    const pttBtn = $("btn-mic-ptt");
    const spkBtn = $("btn-speaker-toggle");
    const mode = app.voice.micMode;

    if (!voiceSupported && mode !== "off") {
      stopMicCapture(false);
    }

    toggleBtn.disabled = !canMic;
    pttBtn.disabled = !canMic;
    if (!voiceSupported) {
      const tip = "当前本地模式未配置 ASR 服务，请点 ⚙ 配置本地 ASR 地址，或切至 OpenAI / Gemini Live";
      toggleBtn.title = tip;
      pttBtn.title = tip;
    } else if (app.brain?.provider && app.brain.provider !== "gemini_live") {
      toggleBtn.title = "开启/关闭 16kHz 连续语音对话（后端能量 VAD 静音 550ms 自动切句送 ASR 转写）";
      pttBtn.title = "按住说话，松手立即发尾包送 ASR 转写";
    } else {
      toggleBtn.title = "开启/关闭 16kHz 连续语音对话（需先解锁并启动监督）";
      pttBtn.title = "按住说话，松手自动结束本轮语音触发响应";
    }
    toggleBtn.dataset.active = mode === "continuous" ? "true" : "false";
    pttBtn.dataset.active = mode === "ptt" ? "true" : "false";
    $("mic-toggle-label").textContent = mode === "continuous" ? "🎙 对话中 (点此闭麦)" : "🎙 持续对话";

    spkBtn.dataset.active = app.voice.speakerEnabled ? "true" : "false";
    const ttsTag = app.brain?.needs_browser_tts ? " (TTS)" : "";
    $("speaker-label").textContent = app.voice.speakerEnabled ? `🔊 扬声器开${ttsTag}` : "🔇 已静音";

    if (mode === "off") {
      $("voice-meter-fill").style.width = "0%";
    }
  }

  async function startMicCapture(mode) {
    if (!app.brain?.running) {
      showToast("请先点击「启动监督」激活 AI 视觉大脑后再开麦", "warn");
      return;
    }
    if (!navigator.mediaDevices || !navigator.mediaDevices.getUserMedia) {
      showToast("当前浏览器非安全上下文（需 localhost 或 HTTPS）无法调用麦克风", "warn", 4500);
      return;
    }
    if (app.voice.micMode !== "off") {
      await stopMicCapture(true);
    }

    // 用户交互手势内同步唤醒扬声器 AudioContext
    ensurePlayContext();

    try {
      const stream = await navigator.mediaDevices.getUserMedia({
        audio: {
          echoCancellation: true,
          noiseSuppression: true,
          autoGainControl: true,
          channelCount: 1,
        },
        video: false,
      });

      const Ctx = window.AudioContext || window.webkitAudioContext;
      const ctx = new Ctx();
      const source = ctx.createMediaStreamSource(stream);
      const processor = ctx.createScriptProcessor(2048, 1, 1);
      const sink = ctx.createGain();
      sink.gain.value = 0;

      app.voice.micMode = mode;
      app.voice.micStream = stream;
      app.voice.micCtx = ctx;
      app.voice.micSource = source;
      app.voice.micProcessor = processor;
      app.voice.micSink = sink;
      app.voice.pcmQueue = [];
      app.voice.pcmSampleCount = 0;

      // 约 160ms = 2560 samples @ 16kHz (5120 bytes)
      const TARGET_SAMPLES = 2560;
      processor.onaudioprocess = (ev) => {
        if (app.voice.micMode === "off") return;
        const input = ev.inputBuffer.getChannelData(0);
        // 实时音量条
        let sumSq = 0;
        for (let i = 0; i < input.length; i++) sumSq += input[i] * input[i];
        const rms = Math.sqrt(sumSq / input.length);
        const pct = Math.min(100, Math.round(rms * 380));
        const meter = $("voice-meter-fill");
        if (meter) meter.style.width = `${pct}%`;

        const pcm16 = downsampleTo16kInt16(input, ctx.sampleRate);
        app.voice.pcmQueue.push(pcm16);
        app.voice.pcmSampleCount += pcm16.length;
        if (app.voice.pcmSampleCount >= TARGET_SAMPLES) {
          flushMicPcmBuffer(false);
        }
      };

      source.connect(processor);
      processor.connect(sink);
      sink.connect(ctx.destination);
      updateVoiceUi();
    } catch (err) {
      await stopMicCapture(false);
      showToast(`无法打开麦克风：${err.message || err.name}`, "error");
    }
  }

  async function stopMicCapture(sendEndSignal = true) {
    const wasActive = app.voice.micMode !== "off";
    app.voice.micMode = "off";

    if (app.voice.micProcessor) {
      app.voice.micProcessor.onaudioprocess = null;
      try { app.voice.micProcessor.disconnect(); } catch (_) {}
      app.voice.micProcessor = null;
    }
    if (app.voice.micSource) {
      try { app.voice.micSource.disconnect(); } catch (_) {}
      app.voice.micSource = null;
    }
    if (app.voice.micSink) {
      try { app.voice.micSink.disconnect(); } catch (_) {}
      app.voice.micSink = null;
    }
    if (app.voice.micCtx) {
      try { app.voice.micCtx.close(); } catch (_) {}
      app.voice.micCtx = null;
    }
    if (app.voice.micStream) {
      app.voice.micStream.getTracks().forEach((t) => {
        try { t.stop(); } catch (_) {}
      });
      app.voice.micStream = null;
    }

    if (wasActive && sendEndSignal && app.brain?.running) {
      flushMicPcmBuffer(true);
    } else {
      app.voice.pcmQueue = [];
      app.voice.pcmSampleCount = 0;
    }
    updateVoiceUi();
  }

  // ==========================================================================
  // 后端数据规范化器
  // ==========================================================================
  function normalizeChannels(rawChannels) {
    let list = [];
    if (Array.isArray(rawChannels)) {
      list = rawChannels
        .map((item) => {
          if (typeof item === "string") return { name: item, fps: null };
          if (item && typeof item === "object") {
            const name = item.channel || item.name || item.id;
            return name ? Object.assign({ name }, item) : null;
          }
          return null;
        })
        .filter(Boolean);
    } else if (rawChannels && typeof rawChannels === "object") {
      list = Object.entries(rawChannels).map(([name, info]) =>
        Object.assign({ name }, info && typeof info === "object" ? info : {})
      );
    }
    // 优先级排布：头顶主全景排第一（3 路时稳居左大窗），双腕紧随其后，pc_webcam 居第 4 位
    list.sort((a, b) => {
      const oa = CHANNEL_ORDER[a.name] ?? 50;
      const ob = CHANNEL_ORDER[b.name] ?? 50;
      return oa !== ob ? oa - ob : a.name.localeCompare(b.name);
    });
    return list;
  }

  function normalizeMetrics(rawMetrics) {
    if (!rawMetrics) return [];
    if (Array.isArray(rawMetrics)) {
      return rawMetrics.filter((m) => m && typeof m === "object" && (m.key || m.label));
    }
    if (typeof rawMetrics === "object") {
      return Object.entries(rawMetrics).map(([key, item]) =>
        item && typeof item === "object"
          ? Object.assign({ key, label: item.label || key }, item)
          : { key, label: key, value: item, level: "ok" }
      );
    }
    return [];
  }

  function normalizeSteps(rawSteps, session) {
    const list = Array.isArray(rawSteps) && rawSteps.length
      ? rawSteps
      : (Array.isArray(session?.steps) ? session.steps : []);
    return list.map((s, idx) => ({
      id: s.id || s.step_id || `step_${idx + 1}`,
      label: s.label || s.title || s.name || s.id || `阶段 ${idx + 1}`,
      status: s.status || "pending",
      detail: s.detail || s.message || "",
    }));
  }

  function normalizeSnapshots(rawSnapshots, sessionId) {
    if (!Array.isArray(rawSnapshots)) return [];
    return rawSnapshots.map((snap, idx) => {
      const id = snap.id || snap.snapshot_id || snap.filename || String(idx);
      const sid = snap.session_id || sessionId || "";
      let src = snap.url || snap.src || "";
      if (!src && snap.data_b64) {
        const mime = snap.mime || "image/jpeg";
        src = snap.data_b64.startsWith("data:") ? snap.data_b64 : `data:${mime};base64,${snap.data_b64}`;
      }
      if (!src && id) {
        const q = new URLSearchParams();
        if (sid) q.set("session_id", sid);
        q.set("id", id);
        src = `/api/live/snapshot?${q.toString()}`;
      }
      return {
        id,
        session_id: sid,
        tag: snap.tag || snap.channel || "诊断抓拍",
        caption: snap.caption || snap.title || "",
        severity: (snap.severity || snap.level || "info").toLowerCase(),
        ts: snap.ts || snap.timestamp || "",
        src,
      };
    });
  }

  function extractSeriesValues(historyEntry) {
    if (!Array.isArray(historyEntry)) return [];
    return historyEntry
      .map((pt) => {
        if (typeof pt === "number") return pt;
        if (pt && typeof pt === "object") {
          const v = pt.value ?? pt.v ?? pt.y;
          return typeof v === "number" ? v : Number(v);
        }
        return NaN;
      })
      .filter((v) => Number.isFinite(v));
  }

  // ==========================================================================
  // 实时指挥舱渲染引擎（支持全量快照 + SSE state_patch 增量合并）
  // ==========================================================================
  function ensureLiveStateBag() {
    if (!app.liveState || typeof app.liveState !== "object") {
      app.liveState = {
        session: null,
        channels: [],
        steps: [],
        metrics: [],
        metric_history: {},
        events: [],
        snapshots: [],
        overlays: {},
        active_alert: null,
        scheduler: app.scheduler,
        brain: app.brain,
        control_delta: app.controlDelta,
      };
    }
    return app.liveState;
  }

  function applyLiveState(state) {
    if (!state || typeof state !== "object") return;
    const prevSid = app.liveState?.session?.session_id || null;
    const nextSid = state.session?.session_id || null;
    if (prevSid && nextSid && prevSid !== nextSid) {
      app.selectedSnapshotId = null;
      app.lastLatestSnapshotId = null;
      app.dismissedFaultKey = null;
      app.dismissedEstopKey = null;
      app.pendingStreamRefresh = true;
    }

    app.liveState = {
      session: state.session ?? null,
      channels: state.channels ?? [],
      steps: state.steps ?? [],
      metrics: state.metrics ?? [],
      metric_history: state.metric_history && typeof state.metric_history === "object" ? state.metric_history : {},
      events: Array.isArray(state.events) ? state.events : [],
      snapshots: Array.isArray(state.snapshots) ? state.snapshots : [],
      overlays: state.overlays && typeof state.overlays === "object" ? state.overlays : {},
      active_alert: state.active_alert ?? null,
      scheduler: state.scheduler ?? app.scheduler,
      brain: state.brain ?? app.brain,
      control_delta: state.control_delta ?? app.controlDelta,
    };
    renderLiveFromState();
  }

  function applyStatePatch(patch) {
    if (!patch || typeof patch !== "object") return;
    const cur = ensureLiveStateBag();

    if ("session" in patch) {
      const prevSid = cur.session?.session_id || null;
      const nextSid = patch.session?.session_id || null;
      cur.session = patch.session;
      if (prevSid && nextSid && prevSid !== nextSid) {
        cur.metrics = [];
        cur.metric_history = {};
        cur.events = [];
        cur.snapshots = [];
        cur.overlays = {};
        app.selectedSnapshotId = null;
        app.lastLatestSnapshotId = null;
        app.dismissedFaultKey = null;
        app.dismissedEstopKey = null;
        app.pendingStreamRefresh = true;
      }
    }
    if ("channels" in patch) cur.channels = patch.channels;
    if ("steps" in patch) cur.steps = patch.steps;
    if ("metrics" in patch) cur.metrics = patch.metrics;
    if ("metric_history" in patch && patch.metric_history && typeof patch.metric_history === "object") {
      cur.metric_history = Object.assign({}, cur.metric_history, patch.metric_history);
    }
    if ("metric_history_delta" in patch && patch.metric_history_delta && typeof patch.metric_history_delta === "object") {
      const hist = Object.assign({}, cur.metric_history);
      Object.entries(patch.metric_history_delta).forEach(([k, pts]) => {
        if (!Array.isArray(pts) || !pts.length) return;
        const arr = Array.isArray(hist[k]) ? hist[k].concat(pts) : pts.slice();
        hist[k] = arr.length > 120 ? arr.slice(-120) : arr;
      });
      cur.metric_history = hist;
    }
    if ("events" in patch && Array.isArray(patch.events)) cur.events = patch.events;
    if ("snapshots" in patch && Array.isArray(patch.snapshots)) cur.snapshots = patch.snapshots;
    if ("overlays" in patch && patch.overlays && typeof patch.overlays === "object") {
      cur.overlays = Object.assign({}, cur.overlays, patch.overlays);
    }
    if ("active_alert" in patch) cur.active_alert = patch.active_alert;
    if ("scheduler" in patch && patch.scheduler) cur.scheduler = patch.scheduler;
    if ("brain" in patch && patch.brain) cur.brain = patch.brain;
    if ("control_delta" in patch && patch.control_delta) cur.control_delta = patch.control_delta;

    renderLiveFromState();
  }

  function appendLiveEvent(ev) {
    if (!ev || typeof ev !== "object") return;
    const cur = ensureLiveStateBag();
    const list = Array.isArray(cur.events) ? cur.events.slice() : [];
    if (!ev.id || !list.some((x) => x.id === ev.id)) {
      list.push(ev);
      if (list.length > 300) list.splice(0, list.length - 300);
      cur.events = list;
    }
    const lvl = (ev.level || "").toLowerCase();
    if (lvl === "warn" || lvl === "error" || lvl === "estop") {
      cur.active_alert = ev;
    }
    renderLiveFromState();
  }

  function renderLiveFromState() {
    const state = ensureLiveStateBag();
    const session = state.session || null;
    const sessionId = session?.session_id || session?.id || state.session_id || "";
    const channels = normalizeChannels(state.channels);
    const steps = normalizeSteps(state.steps, session);
    const metrics = normalizeMetrics(state.metrics);
    const metricHistory = state.metric_history || {};
    const events = Array.isArray(state.events) ? state.events : [];
    const snapshots = normalizeSnapshots(state.snapshots, sessionId);
    const overlays = state.overlays && typeof state.overlays === "object" ? state.overlays : {};

    app.channels = channels;
    const prevJobKey = app.scheduler?.running_job ? `${app.scheduler.running_job.job_id || ""}:${app.scheduler.running_job.skill_id || ""}` : "";
    if (state.scheduler && typeof state.scheduler === "object") {
      app.scheduler = state.scheduler;
    }
    const nextJobKey = app.scheduler?.running_job ? `${app.scheduler.running_job.job_id || ""}:${app.scheduler.running_job.skill_id || ""}` : "";
    if (state.brain && typeof state.brain === "object") {
      app.brain = Object.assign({}, app.brain, state.brain);
    }
    let deltaChanged = false;
    if (state.control_delta && typeof state.control_delta === "object") {
      const prevSeq = app.controlDelta?.seq ?? 0;
      const nextSeq = state.control_delta.seq ?? prevSeq;
      deltaChanged = nextSeq !== prevSeq;
      app.controlDelta = Object.assign({}, app.controlDelta, state.control_delta);
    }

    renderMissionHeader(session, sessionId, channels, steps, snapshots, events, state.active_alert);
    renderFaultAndEstop(state.active_alert, events, snapshots);
    syncVideoWall(channels, overlays);
    renderStepRails(steps, events, channels);
    renderMetrics(metrics, metricHistory);
    renderSnapshots(snapshots);
    renderEventsFeed(events);
    renderSchedulerBar();
    if (prevJobKey !== nextJobKey) {
      renderSkills();
    }
    renderBrainState();
    renderControlDelta(deltaChanged);
    syncBrainChannels(channels);
  }

  function renderMissionHeader(session, sessionId, channels, steps, snapshots, events, activeAlert) {
    const taskName = session?.task_name || session?.title || (channels.length ? "实时遥测会话" : tr("mission_waiting", "Waiting for mission session"));
    const source = session?.source || (channels.length ? "LIVE STREAM" : tr("source_none", "No source"));
    const alertLevel = (activeAlert?.level || "").toLowerCase();
    const schedEstop = Boolean(app.scheduler?.estop_active);
    const sessionStatus = String(session?.status || "").toLowerCase();
    const hasRunningJob = Boolean(app.scheduler?.running_job);
    const hasActiveChannel = channels.some((c) => c && c.active);
    const hasRunningStep = steps.some((s) => s.status === "running");

    let statusLevel = "idle";
    let statusLabel = tr("status_idle", "Idle");
    if (alertLevel === "estop" || schedEstop) {
      statusLevel = "estop";
      statusLabel = "已急停";
    } else if (alertLevel === "error") {
      statusLevel = "error";
      statusLabel = "异常告警";
    } else if (alertLevel === "warn") {
      statusLevel = "warn";
      statusLabel = "注意警告";
    } else if (!hasRunningJob && (sessionStatus === "stopped" || sessionStatus === "aborted" || sessionStatus === "cancelled")) {
      statusLevel = "stopped";
      statusLabel = tr("status_stopped", "Stopped");
    } else if (!hasRunningJob && (sessionStatus === "completed" || sessionStatus === "done" || sessionStatus === "finished")) {
      statusLevel = "done";
      statusLabel = tr("status_archived", "Archived");
    } else if (hasRunningJob || hasActiveChannel || hasRunningStep) {
      statusLevel = "live";
      statusLabel = tr("status_live", "Live");
    } else if (channels.length > 0 || session) {
      statusLevel = "stopped";
      statusLabel = tr("status_archived", "Archived");
    }

    $("mission-status-pill").dataset.level = statusLevel;
    $("mission-status-pill").textContent = statusLabel;
    $("mission-title").textContent = taskName;
    $("mission-title").title = taskName;
    $("mission-source-chip").textContent = source;

    // 同步汇报大屏顶部条
    $("present-status-pill").dataset.level = statusLevel;
    $("present-status-pill").textContent = statusLabel;
    $("present-mission-title").textContent = taskName;
    $("present-source-chip").textContent = source;
    $("present-session-id").textContent = sessionId ? `ID ${sessionId}` : "SESSION —";
    $("present-stat-channels").textContent = String(channels.length);
    const doneCount = steps.filter((s) => s.status === "done").length;
    $("present-stat-steps").textContent = steps.length ? `${doneCount} / ${steps.length}` : "脉搏模式";
    $("present-stat-snapshots").textContent = String(snapshots.length);
  }

  function renderStepRails(steps, events, channels) {
    const doneCount = steps.filter((s) => s.status === "done").length;
    const track = $("step-rail-track");
    const presentRail = $("present-step-rail");

    if (steps.length > 0) {
      $("steps-panel-title").textContent = "任务进度";
      $("steps-progress-chip").textContent = `${doneCount} / ${steps.length}`;

      track.innerHTML = steps
        .map((s, idx) => {
          const icon = s.status === "done" ? "✓" : s.status === "error" ? "!" : String(idx + 1);
          const clean = stripCircledPrefix(s.label);
          const tip = `${s.label} · ${STEP_STATUS_TEXT[s.status] || s.status}${s.detail ? " — " + s.detail : ""}`;
          return `
            <div class="step-capsule" data-status="${escapeHtml(s.status)}" title="${escapeHtml(tip)}">
              <span class="step-cap-idx">${escapeHtml(icon)}</span>
              <span class="step-cap-text">${escapeHtml(clean || s.label)}</span>
            </div>`;
        })
        .join("");

      presentRail.innerHTML = steps
        .map((s, idx) => {
          const icon = s.status === "done" ? "✓" : s.status === "error" ? "!" : String(idx + 1);
          const clean = stripCircledPrefix(s.label);
          return `
            <div class="present-step-pill" data-status="${escapeHtml(s.status)}">
              <span class="present-step-num">${escapeHtml(icon)}</span>
              <span class="present-step-label" title="${escapeHtml(s.label)}">${escapeHtml(clean || s.label)}</span>
            </div>`;
        })
        .join("");
      return;
    }

    // 无步骤清单 -> 自动切换为「实时任务脉搏」
    $("steps-panel-title").textContent = "任务脉搏";
    $("steps-progress-chip").textContent = channels.length ? "LIVE" : "待机";
    const latestEvt = events.length ? events[events.length - 1] : null;
    const pulseText = latestEvt?.title || (channels.length ? "实时视频与遥测脉搏流式同步中" : "等待任务步骤或实时事件接入");
    track.innerHTML = `
      <div class="step-capsule" data-status="${channels.length ? "running" : "pending"}">
        <span class="step-cap-idx">●</span>
        <span class="step-cap-text">${escapeHtml(pulseText)}</span>
      </div>`;
    presentRail.innerHTML = `
      <div class="present-step-pill" data-status="${channels.length ? "running" : "pending"}">
        <span class="present-step-num">●</span>
        <span class="present-step-label">${escapeHtml(pulseText)}</span>
      </div>`;
  }

  function renderFaultAndEstop(activeAlert, events, snapshots) {
    const schedEstop = Boolean(app.scheduler?.estop_active);
    let alertObj = activeAlert && typeof activeAlert === "object" ? activeAlert : null;
    if (!alertObj) {
      for (let i = events.length - 1; i >= 0; i--) {
        const lvl = (events[i]?.level || "").toLowerCase();
        if (lvl === "warn" || lvl === "error" || lvl === "estop") {
          alertObj = events[i];
          break;
        }
      }
    }
    if (!alertObj && schedEstop) {
      alertObj = {
        level: "estop",
        title: "紧急停止 E-STOP 已生效",
        reason: app.scheduler?.estop_reason || "全部受控任务与 Live 视觉大脑已中止",
        hint: "确认现场安全后可重新启动任务复位。",
        ts: app.scheduler?.estop_at || "",
      };
    }

    const estopBanner = $("estop-banner");
    const faultStrip = $("fault-dossier");

    if (!alertObj) {
      estopBanner.hidden = true;
      faultStrip.hidden = true;
      return;
    }

    const level = (alertObj.level || "warn").toLowerCase();
    const isEstop = level === "estop" || schedEstop;
    const alertKey = `${level}|${alertObj.title || ""}|${alertObj.ts || ""}`;
    const estopKey = `estop|${app.scheduler?.estop_at || alertObj.ts || ""}|${app.scheduler?.estop_reason || alertObj.reason || ""}`;

    if (isEstop && app.dismissedEstopKey !== estopKey) {
      estopBanner.hidden = false;
      $("estop-banner-title").textContent = (level === "estop" ? alertObj.title : "紧急停止 E-STOP 已生效") || "已执行最高优先级紧急停止";
      $("estop-banner-reason").textContent = (level === "estop" ? alertObj.reason : app.scheduler?.estop_reason) || alertObj.hint || "全部受控子进程与 Live 视觉大脑已中止";
      $("estop-banner-time").textContent = formatTime(app.scheduler?.estop_at || alertObj.ts);
      estopBanner.dataset.key = estopKey;
    } else if (!isEstop) {
      estopBanner.hidden = true;
    }

    if (app.dismissedFaultKey === alertKey) {
      faultStrip.hidden = true;
      return;
    }

    faultStrip.hidden = false;
    faultStrip.dataset.level = level;
    faultStrip.dataset.key = alertKey;
    $("fault-badge").textContent = LEVEL_TEXT[level] || level.toUpperCase();
    $("fault-title").textContent = alertObj.title || "检测到运行异常";
    $("fault-reason").textContent = alertObj.reason || "请结合实时视频与诊断定格图排查";
    $("fault-hint").textContent = alertObj.hint ? `（建议：${alertObj.hint}）` : "";
    $("fault-time").textContent = formatTime(alertObj.ts);

    const linkedSnap =
      snapshots.find((s) => s.id === alertObj.snapshot_id) ||
      [...snapshots].reverse().find((s) => s.severity === "error" || s.severity === "warn" || s.severity === "estop") ||
      snapshots[snapshots.length - 1];

    const snapBtn = $("btn-fault-snapshot");
    if (linkedSnap && linkedSnap.src) {
      snapBtn.hidden = false;
      snapBtn.onclick = () => openSnapshotsLightbox(snapshots, linkedSnap.id);
    } else {
      snapBtn.hidden = true;
    }
  }

  // ==========================================================================
  // 多路视频自适应宫格（1路全屏 / 2路并排 / 3路1大+2小 / 4路2×2）+ Canvas HUD
  // ==========================================================================
  function clearTileTimers(entry) {
    if (!entry) return;
    if (entry.reconnectTimer) {
      window.clearTimeout(entry.reconnectTimer);
      entry.reconnectTimer = null;
    }
    if (entry.pollTimer) {
      window.clearTimeout(entry.pollTimer);
      entry.pollTimer = null;
    }
  }

  function disposeVideoTile(entry) {
    if (!entry) return;
    entry.disposed = true;
    clearTileTimers(entry);
    try { entry.resizeObs?.disconnect(); } catch (_) {}
    entry.img.src = "";
    entry.tile.remove();
  }

  function releaseAllLiveConnections() {
    for (const entry of app.channelTiles.values()) {
      clearTileTimers(entry);
      entry.img.src = "";
    }
    if (app.sseReconnectTimer) {
      window.clearTimeout(app.sseReconnectTimer);
      app.sseReconnectTimer = null;
    }
    if (app.sse) {
      try { app.sse.close(); } catch (_) {}
      app.sse = null;
    }
  }

  function buildMjpegUrl(channelName) {
    return `/api/live/stream.mjpg?channel=${encodeURIComponent(channelName)}&r=${Date.now()}_${Math.floor(Math.random() * 10000)}`;
  }

  function buildSnapshotFrameUrl(channelName) {
    return `/api/live/frame.jpg?channel=${encodeURIComponent(channelName)}&t=${Date.now()}_${Math.floor(Math.random() * 10000)}`;
  }

  function startTilePollingFallback(entry, reason = "fallback") {
    if (!entry || entry.disposed || !app.channelTiles.has(entry.name)) return;
    clearTileTimers(entry);
    entry.mode = "poll";
    entry.mjpegRetryAt = Date.now() + 6000;
    const step = () => {
      if (entry.disposed || entry.mode !== "poll" || !app.channelTiles.has(entry.name)) return;
      if (document.hidden || app.activeView !== "live") {
        entry.pollTimer = window.setTimeout(step, 900);
        return;
      }
      if (Date.now() >= entry.mjpegRetryAt) {
        reconnectVideoTile(entry, `${reason}_recover_mjpeg`, true);
        return;
      }
      entry.pollInFlight = true;
      entry.img.src = buildSnapshotFrameUrl(entry.name);
    };
    step();
  }

  function reconnectVideoTile(entry, reason = "manual", force = false) {
    if (!entry || entry.disposed || !app.channelTiles.has(entry.name)) return;
    const now = Date.now();
    if (!force && (now - (entry.lastReconnectAt || 0)) < 900) return;
    entry.lastReconnectAt = now;
    clearTileTimers(entry);
    entry.mode = "mjpeg";
    entry.pollInFlight = false;
    entry.connectToken = (entry.connectToken || 0) + 1;
    const token = entry.connectToken;
    // 先显式断开旧连接释放同源 HTTP/1.1 连接槽位，再挂新 MJPEG 流
    entry.img.src = "";
    entry.reconnectTimer = window.setTimeout(() => {
      entry.reconnectTimer = null;
      if (entry.disposed || entry.connectToken !== token || !app.channelTiles.has(entry.name)) return;
      entry.img.src = buildMjpegUrl(entry.name);
    }, 35);
  }

  function reconnectAllVideoTiles(reason = "manual", opts = {}) {
    const force = Boolean(opts.force);
    const target = String(opts.target || "all").toLowerCase();
    let count = 0;
    for (const [name, entry] of app.channelTiles.entries()) {
      if (target && target !== "all" && name.toLowerCase() !== target) continue;
      entry.errorCount = 0;
      reconnectVideoTile(entry, reason, force);
      count += 1;
    }
    return count;
  }

  function ensureVideoTilesHealthy(reason = "health_check") {
    if (document.hidden || app.activeView !== "live") return;
    const now = Date.now();
    const chMap = new Map((app.channels || []).map((c) => [c.name, c]));
    for (const [name, entry] of app.channelTiles.entries()) {
      const ch = chMap.get(name);
      const isActive = Boolean(ch && ch.active);
      if (entry.mode === "error") {
        reconnectVideoTile(entry, `${reason}_error`, false);
      } else if (entry.mode === "poll" && isActive && now >= (entry.mjpegRetryAt || 0)) {
        reconnectVideoTile(entry, `${reason}_poll_recover`, false);
      } else if (
        isActive &&
        !entry.reconnectTimer &&
        entry.mode === "mjpeg" &&
        (!entry.img.getAttribute("src") || (entry.img.naturalWidth === 0 && (now - (entry.lastReconnectAt || 0)) > 2500))
      ) {
        reconnectVideoTile(entry, `${reason}_empty_frame`, false);
      }
    }
  }

  function syncVideoWall(channels, overlays) {
    const standby = $("radar-standby");
    const grid = $("video-grid");
    $("video-channel-count").textContent = `${channels.length} 路在线`;

    if (channels.length === 0) {
      standby.hidden = false;
      grid.hidden = true;
      for (const [, entry] of app.channelTiles.entries()) {
        disposeVideoTile(entry);
      }
      app.channelTiles.clear();
      app.focusedChannel = null;
      app.pendingStreamRefresh = false;
      $("btn-reset-focus").hidden = true;
      return;
    }

    standby.hidden = true;
    grid.hidden = false;
    grid.dataset.count = String(Math.min(channels.length, 4));

    const activeNames = new Set(channels.map((c) => c.name));
    for (const [name, entry] of app.channelTiles.entries()) {
      if (!activeNames.has(name)) {
        disposeVideoTile(entry);
        app.channelTiles.delete(name);
      }
    }

    if (app.focusedChannel && !activeNames.has(app.focusedChannel)) {
      app.focusedChannel = null;
    }
    grid.classList.toggle("has-focus", Boolean(app.focusedChannel));
    $("btn-reset-focus").hidden = !app.focusedChannel;

    const shouldRefreshForSession = Boolean(app.pendingStreamRefresh);
    app.pendingStreamRefresh = false;

    // 按优先级顺序增量挂载（正常流不重建 img；断流/新会话/恢复出流时自动自愈重连）
    channels.forEach((ch, idx) => {
      let entry = app.channelTiles.get(ch.name);
      let isNewTile = false;
      if (!entry) {
        entry = createVideoTile(ch.name);
        app.channelTiles.set(ch.name, entry);
        grid.appendChild(entry.tile);
        isNewTile = true;
      }
      // 保持 DOM 顺序与优先顺序一致（仅在位置确实不对时移动）
      if (grid.children[idx] !== entry.tile) {
        grid.insertBefore(entry.tile, grid.children[idx] || null);
      }

      const serverSeq = Number(ch.seq || 0);
      const isActive = Boolean(ch.active);
      if (!isNewTile) {
        const resumedFromIdle = !entry.wasActive && isActive;
        const seqReset = entry.lastServerSeq > 0 && serverSeq > 0 && serverSeq < entry.lastServerSeq;
        if (shouldRefreshForSession || resumedFromIdle || seqReset) {
          entry.errorCount = 0;
          reconnectVideoTile(
            entry,
            shouldRefreshForSession ? "new_session" : (resumedFromIdle ? "channel_resumed" : "seq_reset"),
            true
          );
        } else if (isActive && entry.mode === "error") {
          reconnectVideoTile(entry, "channel_active_recover", false);
        }
      }
      entry.lastServerSeq = serverSeq;
      entry.wasActive = isActive;

      entry.tile.classList.toggle("is-focused", app.focusedChannel === ch.name);
      const fpsVal = ch.fps != null && Number.isFinite(Number(ch.fps)) ? `${Number(ch.fps).toFixed(1)} FPS` : "LIVE";
      entry.fpsEl.textContent = entry.mode === "poll" ? `${fpsVal} · POLL` : fpsVal;

      const ov = overlays[ch.name] || null;
      entry.overlay = ov;
      if (ov && ov.hud_note) {
        entry.noteEl.hidden = false;
        entry.noteEl.textContent = ov.hud_note;
      } else {
        entry.noteEl.hidden = true;
      }
      drawChannelHud(entry);
    });
  }

  function createVideoTile(channelName) {
    const tile = document.createElement("div");
    tile.className = "video-tile";
    tile.dataset.channel = channelName;

    const img = document.createElement("img");
    img.className = "video-img";
    img.alt = `Live channel ${channelName}`;
    img.decoding = "async";

    const canvas = document.createElement("canvas");
    canvas.className = "hud-canvas";

    const topHud = document.createElement("div");
    topHud.className = "video-tile-hud-top";
    topHud.innerHTML = `
      <div class="video-badge-group">
        <span class="live-pill-overlay"><span class="dot"></span>LIVE</span>
        <span class="channel-pill-overlay">${escapeHtml(channelName)}</span>
      </div>
      <span class="fps-pill-overlay tabular">LIVE</span>`;

    const bottomHud = document.createElement("div");
    bottomHud.className = "video-tile-hud-bottom";
    bottomHud.innerHTML = `
      <span class="video-note-pill" hidden></span>
      <span class="video-focus-hint">点击聚焦</span>`;

    tile.appendChild(img);
    tile.appendChild(canvas);
    tile.appendChild(topHud);
    tile.appendChild(bottomHud);

    const entry = {
      name: channelName,
      tile,
      img,
      canvas,
      fpsEl: topHud.querySelector(".fps-pill-overlay"),
      noteEl: bottomHud.querySelector(".video-note-pill"),
      overlay: null,
      mode: "mjpeg",
      errorCount: 0,
      connectToken: 0,
      reconnectTimer: null,
      pollTimer: null,
      pollInFlight: false,
      mjpegRetryAt: 0,
      lastReconnectAt: Date.now(),
      lastServerSeq: 0,
      wasActive: false,
      disposed: false,
      streamUrl: `/api/live/stream.mjpg?channel=${encodeURIComponent(channelName)}`,
      resizeObs: null,
    };

    img.addEventListener("load", () => {
      if (entry.disposed) return;
      drawChannelHud(entry);
      if (entry.mode === "poll") {
        entry.pollInFlight = false;
        if (!entry.pollTimer) {
          entry.pollTimer = window.setTimeout(() => {
            entry.pollTimer = null;
            if (entry.disposed || entry.mode !== "poll" || !app.channelTiles.has(channelName)) return;
            if (Date.now() >= entry.mjpegRetryAt) {
              reconnectVideoTile(entry, "poll_recover_mjpeg", true);
              return;
            }
            if (!document.hidden && app.activeView === "live") {
              entry.pollInFlight = true;
              img.src = buildSnapshotFrameUrl(channelName);
            } else {
              entry.pollTimer = window.setTimeout(() => {
                entry.pollTimer = null;
                startTilePollingFallback(entry, "poll_resume");
              }, 800);
            }
          }, 180);
        }
      } else {
        entry.errorCount = 0;
      }
    });

    img.addEventListener("error", () => {
      if (entry.disposed || !app.channelTiles.has(channelName)) return;
      // 主动置空 src 释放旧连接时触发的 error 忽略不计
      if (!img.getAttribute("src")) return;
      if (entry.mode === "poll") {
        entry.pollInFlight = false;
        if (!entry.pollTimer) {
          entry.pollTimer = window.setTimeout(() => {
            entry.pollTimer = null;
            if (entry.disposed || entry.mode !== "poll" || !app.channelTiles.has(channelName)) return;
            img.src = buildSnapshotFrameUrl(channelName);
          }, 450);
        }
        return;
      }
      entry.errorCount += 1;
      entry.mode = "error";
      clearTileTimers(entry);
      if (entry.errorCount <= 1) {
        entry.reconnectTimer = window.setTimeout(() => {
          entry.reconnectTimer = null;
          reconnectVideoTile(entry, "mjpeg_retry", true);
        }, 550);
      } else {
        // 连续 MJPEG 失败时立刻进入 180ms 连续帧轮询模式，绝不永久定格静态旧图
        startTilePollingFallback(entry, "mjpeg_error");
      }
    });

    img.src = buildMjpegUrl(channelName);

    tile.addEventListener("click", () => {
      app.focusedChannel = app.focusedChannel === channelName ? null : channelName;
      const grid = $("video-grid");
      grid.classList.toggle("has-focus", Boolean(app.focusedChannel));
      $("btn-reset-focus").hidden = !app.focusedChannel;
      for (const [k, item] of app.channelTiles.entries()) {
        item.tile.classList.toggle("is-focused", app.focusedChannel === k);
      }
      ensureVideoTilesHealthy("tile_focus");
      window.requestAnimationFrame(() => redrawAllCanvases());
    });

    const resizeObs = new ResizeObserver(() => drawChannelHud(entry));
    resizeObs.observe(tile);
    entry.resizeObs = resizeObs;
    return entry;
  }

  function redrawAllCanvases() {
    for (const entry of app.channelTiles.values()) {
      drawChannelHud(entry);
    }
  }

  function computeContainedRect(cw, ch, nw, nh) {
    if (!nw || !nh || !cw || !ch) return { ox: 0, oy: 0, rw: cw, rh: ch };
    const cr = cw / ch;
    const ir = nw / nh;
    if (ir > cr) {
      const rw = cw;
      const rh = cw / ir;
      return { ox: 0, oy: (ch - rh) / 2, rw, rh };
    }
    const rh = ch;
    const rw = ch * ir;
    return { ox: (cw - rw) / 2, oy: 0, rw, rh };
  }

  function drawRoundedTag(ctx, text, x, y, bgColor, fgColor = "#ffffff") {
    ctx.save();
    ctx.font = '600 11px "Segoe UI", "PingFang SC", "Microsoft YaHei UI", sans-serif';
    const padX = 6;
    const h = 19;
    const w = ctx.measureText(text).width + padX * 2;
    const safeTop = 32;
    const safeBottom = Math.max(safeTop + h, ctx.canvas.clientHeight - 32 - h);
    const rx = Math.max(6, Math.min(x, ctx.canvas.clientWidth - w - 6));
    const ry = Math.max(safeTop, Math.min(y, safeBottom));
    const r = 4;

    ctx.beginPath();
    ctx.moveTo(rx + r, ry);
    ctx.lineTo(rx + w - r, ry);
    ctx.quadraticCurveTo(rx + w, ry, rx + w, ry + r);
    ctx.lineTo(rx + w, ry + h - r);
    ctx.quadraticCurveTo(rx + w, ry + h, rx + w - r, ry + h);
    ctx.lineTo(rx + r, ry + h);
    ctx.quadraticCurveTo(rx, ry + h, rx, ry + h - r);
    ctx.lineTo(rx, ry + r);
    ctx.quadraticCurveTo(rx, ry, rx + r, ry);
    ctx.closePath();

    ctx.fillStyle = bgColor;
    ctx.fill();
    ctx.fillStyle = fgColor;
    ctx.textBaseline = "middle";
    ctx.fillText(text, rx + padX, ry + h / 2 + 0.5);
    ctx.restore();
  }

  function drawChannelHud(entry) {
    const { canvas, tile, img, overlay } = entry;
    const cw = tile.clientWidth;
    const ch = tile.clientHeight;
    if (!cw || !ch) return;

    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    if (canvas.width !== Math.round(cw * dpr) || canvas.height !== Math.round(ch * dpr)) {
      canvas.width = Math.round(cw * dpr);
      canvas.height = Math.round(ch * dpr);
    }

    const ctx = canvas.getContext("2d");
    if (!ctx) return;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, cw, ch);

    if (!app.hudEnabled || !overlay || typeof overlay !== "object") return;

    const { ox, oy, rw, rh } = computeContainedRect(cw, ch, img.naturalWidth, img.naturalHeight);
    const toX = (nx) => ox + Math.max(0, Math.min(1, Number(nx) || 0)) * rw;
    const toY = (ny) => oy + Math.max(0, Math.min(1, Number(ny) || 0)) * rh;

    (Array.isArray(overlay.boxes) ? overlay.boxes : []).forEach((b) => {
      const x = toX(b.x);
      const y = toY(b.y);
      const w = Math.max(4, (Number(b.w) || 0) * rw);
      const h = Math.max(4, (Number(b.h) || 0) * rh);
      const color = b.color || "#22d3ee";

      ctx.save();
      ctx.fillStyle = color;
      ctx.globalAlpha = 0.08;
      ctx.fillRect(x, y, w, h);
      ctx.globalAlpha = 0.55;
      ctx.strokeStyle = color;
      ctx.lineWidth = 1.2;
      ctx.strokeRect(x, y, w, h);

      const corner = Math.min(13, w * 0.28, h * 0.28);
      ctx.globalAlpha = 0.98;
      ctx.lineWidth = 2.2;
      ctx.beginPath();
      ctx.moveTo(x, y + corner); ctx.lineTo(x, y); ctx.lineTo(x + corner, y);
      ctx.moveTo(x + w - corner, y); ctx.lineTo(x + w, y); ctx.lineTo(x + w, y + corner);
      ctx.moveTo(x + w, y + h - corner); ctx.lineTo(x + w, y + h); ctx.lineTo(x + w - corner, y + h);
      ctx.moveTo(x + corner, y + h); ctx.lineTo(x, y + h); ctx.lineTo(x, y + h - corner);
      ctx.stroke();
      ctx.restore();

      if (b.label) {
        const tagY = y >= 56 ? y - 22 : y + 5;
        drawRoundedTag(ctx, b.label, x, tagY, "rgba(6, 10, 17, 0.84)", color);
      }
    });

    (Array.isArray(overlay.arrows) ? overlay.arrows : []).forEach((a) => {
      const x1 = toX(a.x1);
      const y1 = toY(a.y1);
      const x2 = toX(a.x2);
      const y2 = toY(a.y2);
      const color = a.color || "#f59e0b";
      const angle = Math.atan2(y2 - y1, x2 - x1);
      const headLen = 10;

      ctx.save();
      ctx.strokeStyle = color;
      ctx.fillStyle = color;
      ctx.lineWidth = 2.2;
      ctx.beginPath();
      ctx.moveTo(x1, y1);
      ctx.lineTo(x2, y2);
      ctx.stroke();

      ctx.beginPath();
      ctx.moveTo(x2, y2);
      ctx.lineTo(x2 - headLen * Math.cos(angle - Math.PI / 6), y2 - headLen * Math.sin(angle - Math.PI / 6));
      ctx.lineTo(x2 - headLen * Math.cos(angle + Math.PI / 6), y2 - headLen * Math.sin(angle + Math.PI / 6));
      ctx.closePath();
      ctx.fill();
      ctx.restore();

      if (a.label) {
        drawRoundedTag(ctx, a.label, (x1 + x2) / 2 + 5, (y1 + y2) / 2 - 9, "rgba(6, 10, 17, 0.85)", color);
      }
    });

    (Array.isArray(overlay.points) ? overlay.points : []).forEach((p) => {
      const px = toX(p.x);
      const py = toY(p.y);
      const color = p.color || "#10b981";

      ctx.save();
      ctx.strokeStyle = color;
      ctx.fillStyle = color;
      ctx.lineWidth = 1.6;
      ctx.beginPath();
      ctx.arc(px, py, 7, 0, Math.PI * 2);
      ctx.stroke();
      ctx.beginPath();
      ctx.moveTo(px - 10, py); ctx.lineTo(px - 3.5, py);
      ctx.moveTo(px + 3.5, py); ctx.lineTo(px + 10, py);
      ctx.moveTo(px, py - 10); ctx.lineTo(px, py - 3.5);
      ctx.moveTo(px, py + 3.5); ctx.lineTo(px, py + 10);
      ctx.stroke();
      ctx.beginPath();
      ctx.arc(px, py, 2.2, 0, Math.PI * 2);
      ctx.fill();
      ctx.restore();

      if (p.label) {
        drawRoundedTag(ctx, p.label, px + 10, py - 9, "rgba(6, 10, 17, 0.84)", color);
      }
    });
  }

  // ==========================================================================
  // 动态指标卡（单行 6 列 + SVG Sparkline）
  // ==========================================================================
  function buildSparklineSvg(values, level) {
    const colorMap = { ok: "var(--accent-cyan)", warn: "var(--accent-amber)", error: "var(--accent-crimson)" };
    const stroke = colorMap[level] || colorMap.ok;
    const w = 140;
    const h = 24;
    if (!values || values.length < 2) {
      return `<svg class="metric-sparkline" viewBox="0 0 ${w} ${h}" preserveAspectRatio="none" aria-hidden="true"><line x1="0" y1="${h - 4}" x2="${w}" y2="${h - 4}" stroke="${stroke}" stroke-opacity="0.28" stroke-dasharray="3 3" stroke-width="1.2"/></svg>`;
    }
    const min = Math.min(...values);
    const max = Math.max(...values);
    const span = max - min || 1;
    const padY = 3;
    const pts = values.map((v, i) => [
      (i / (values.length - 1)) * (w - 4) + 2,
      h - padY - ((v - min) / span) * (h - padY * 2),
    ]);
    const linePath = pts.map(([x, y], i) => `${i === 0 ? "M" : "L"}${x.toFixed(1)},${y.toFixed(1)}`).join(" ");
    const areaPath = `${linePath} L${pts[pts.length - 1][0].toFixed(1)},${h} L${pts[0][0].toFixed(1)},${h} Z`;
    const [lx, ly] = pts[pts.length - 1];

    return `
      <svg class="metric-sparkline" viewBox="0 0 ${w} ${h}" preserveAspectRatio="none" aria-hidden="true">
        <path d="${areaPath}" fill="${stroke}" fill-opacity="0.15"/>
        <path d="${linePath}" fill="none" stroke="${stroke}" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"/>
        <circle cx="${lx.toFixed(1)}" cy="${ly.toFixed(1)}" r="2.4" fill="${stroke}"/>
      </svg>`;
  }

  function renderMetrics(metrics, metricHistory) {
    const grid = $("metrics-grid");
    $("present-metrics-count").textContent = `${metrics.length} 项`;
    if (!metrics.length) {
      grid.style.gridTemplateColumns = "1fr";
      grid.innerHTML = '<div class="empty-inline">等待实时指标上报（metric 事件接入后自动生成 6 列动态趋势仪表条）</div>';
      return;
    }

    const cols = Math.min(Math.max(metrics.length, 2), 6);
    grid.style.gridTemplateColumns = `repeat(${cols}, minmax(0, 1fr))`;

    grid.innerHTML = metrics
      .slice(0, 6)
      .map((m) => {
        const key = m.key || m.label;
        const level = (m.level || "ok").toLowerCase();
        const series = extractSeriesValues(metricHistory[key]);
        return `
          <article class="metric-card" data-level="${escapeHtml(level)}">
            <div class="metric-top">
              <span class="metric-label" title="${escapeHtml(m.label || key)}">${escapeHtml(m.label || key)}</span>
              <span class="metric-level-dot"></span>
            </div>
            <div class="metric-val-row">
              <div class="metric-value tabular">
                ${escapeHtml(formatNumber(m.value))}${m.unit ? `<span class="metric-unit">${escapeHtml(m.unit)}</span>` : ""}
              </div>
              ${m.expect ? `<span class="metric-expect tabular" title="期望 ${escapeHtml(m.expect)}">${escapeHtml(m.expect)}</span>` : ""}
            </div>
            ${buildSparklineSvg(series, level)}
          </article>`;
      })
      .join("");
  }

  // ==========================================================================
  // 视觉诊断快照画廊（同步右侧 Tab 3 与汇报大屏第二屏）+ 灯箱
  // ==========================================================================
  function renderSnapshots(snapshots) {
    $("snapshot-count").textContent = `${snapshots.length} 张诊断快照`;
    $("present-snap-count").textContent = `${snapshots.length} 张`;
    const badgeEl = $("rail-badge-snaps");
    badgeEl.textContent = String(snapshots.length);

    const hasSnaps = snapshots.length > 0;
    $("snapshot-empty").hidden = hasSnaps;
    $("snapshot-hero-wrap").hidden = !hasSnaps;
    $("btn-open-latest-lightbox").disabled = !hasSnaps;

    $("present-snap-empty").hidden = hasSnaps;
    $("present-snap-hero").hidden = !hasSnaps;
    $("btn-present-lightbox").disabled = !hasSnaps;

    if (!hasSnaps) {
      $("snapshot-strip").hidden = true;
      return;
    }

    const latestId = snapshots[snapshots.length - 1].id;
    if (latestId !== app.lastLatestSnapshotId) {
      if (app.lastLatestSnapshotId !== null && app.activeRailTab !== "snapshots") {
        app.unseenSnapshots = true;
        badgeEl.classList.add("has-new");
      }
      app.lastLatestSnapshotId = latestId;
      app.selectedSnapshotId = latestId;
    } else if (!app.selectedSnapshotId || !snapshots.some((s) => s.id === app.selectedSnapshotId)) {
      app.selectedSnapshotId = latestId;
    }

    const current = snapshots.find((s) => s.id === app.selectedSnapshotId) || snapshots[snapshots.length - 1];

    // 调试态侧栏快照
    const heroImg = $("snapshot-hero-img");
    if (heroImg.dataset.src !== current.src) {
      heroImg.src = current.src;
      heroImg.dataset.src = current.src;
    }
    $("snapshot-hero-sev").dataset.sev = current.severity;
    $("snapshot-hero-sev").textContent = current.severity.toUpperCase();
    $("snapshot-hero-tag").textContent = current.tag;
    $("snapshot-hero-caption").textContent = current.caption || "点击画面打开灯箱";
    $("snapshot-hero-time").textContent = formatTime(current.ts);

    // 汇报大屏快照同步
    const pImg = $("present-snap-img");
    if (pImg.dataset.src !== current.src) {
      pImg.src = current.src;
      pImg.dataset.src = current.src;
    }
    $("present-snap-sev").dataset.sev = current.severity;
    $("present-snap-sev").textContent = current.severity.toUpperCase();
    $("present-snap-tag").textContent = current.tag;
    $("present-snap-caption").textContent = current.caption || "视觉诊断定格图";
    $("present-snap-time").textContent = formatTime(current.ts);

    const openLb = () => openSnapshotsLightbox(snapshots, current.id);
    $("snapshot-hero-btn").onclick = openLb;
    $("btn-open-latest-lightbox").onclick = openLb;
    $("present-snap-btn").onclick = openLb;
    $("btn-present-lightbox").onclick = openLb;

    const strip = $("snapshot-strip");
    if (snapshots.length > 1) {
      strip.hidden = false;
      strip.innerHTML = snapshots
        .slice(-12)
        .reverse()
        .map((s) => `
          <button type="button" class="snap-thumb ${s.id === current.id ? "is-active" : ""}" data-snap-id="${escapeHtml(s.id)}" title="${escapeHtml(s.tag + " · " + s.caption)}">
            <img src="${escapeHtml(s.src)}" alt="${escapeHtml(s.tag)}">
          </button>`)
        .join("");
      strip.querySelectorAll(".snap-thumb").forEach((btn) => {
        btn.addEventListener("click", () => {
          app.selectedSnapshotId = btn.dataset.snapId;
          renderSnapshots(snapshots);
        });
      });
    } else {
      strip.hidden = true;
    }
  }

  function openSnapshotsLightbox(items, startId) {
    if (!items || !items.length) return;
    app.lightboxItems = items;
    const idx = items.findIndex((i) => i.id === startId);
    app.lightboxIdx = idx >= 0 ? idx : items.length - 1;
    renderLightboxItem();
    openModal("modal-lightbox");
  }

  function renderLightboxItem() {
    const item = app.lightboxItems[app.lightboxIdx];
    if (!item) return;
    const sev = (item.severity || "info").toLowerCase();
    $("lightbox-sev").dataset.sev = sev;
    $("lightbox-sev").textContent = sev.toUpperCase();
    $("lightbox-title").textContent = item.tag || "诊断图像";
    $("lightbox-caption").textContent = [item.caption, formatTime(item.ts)].filter(Boolean).join(" · ");
    $("lightbox-counter").textContent = `${app.lightboxIdx + 1} / ${app.lightboxItems.length}`;
    $("lightbox-img").src = item.src;
    $("btn-lightbox-prev").disabled = app.lightboxItems.length <= 1;
    $("btn-lightbox-next").disabled = app.lightboxItems.length <= 1;
  }

  function renderEventsFeed(events) {
    const feed = $("events-feed");
    const filtered = events
      .filter((ev) => {
        if (app.eventFilter === "alerts") {
          const l = (ev.level || "").toLowerCase();
          return l === "warn" || l === "error" || l === "estop";
        }
        return true;
      })
      .slice(-30)
      .reverse();

    if (!filtered.length) {
      feed.innerHTML = '<div class="empty-inline">暂无符合筛选条件的实时事件</div>';
      return;
    }

    feed.innerHTML = filtered
      .map((ev) => {
        const lvl = (ev.level || "info").toLowerCase();
        return `
          <div class="event-row" data-level="${escapeHtml(lvl)}">
            <span class="event-lvl">${escapeHtml(lvl)}</span>
            <div>
              <div class="event-title">${escapeHtml(ev.title || "系统事件")}</div>
              ${ev.reason ? `<div class="event-reason">${escapeHtml(ev.reason)}</div>` : ""}
            </div>
            <span class="event-time tabular">${escapeHtml(formatTime(ev.ts))}</span>
          </div>`;
      })
      .join("");
  }

  // ==========================================================================
  // 泛化技能注册表控制台（Tab 2）+ 顶置任务状态条
  // ==========================================================================
  async function loadSkills() {
    try {
      const data = await apiFetch("/api/skills");
      const list = Array.isArray(data) ? data : (data.skills || data.items || []);
      app.skills = list;
      if (data.running_job !== undefined || data.locked !== undefined) {
        app.scheduler = Object.assign({}, app.scheduler, {
          running_job: data.running_job ?? app.scheduler.running_job,
          locked: data.locked ?? Boolean(data.running_job),
        });
      }
      renderSchedulerBar();
      renderSkills();
    } catch (err) {
      $("skills-list").innerHTML = `<div class="empty-inline">加载技能注册表失败：${escapeHtml(err.message)}</div>`;
    }
  }

  function renderSchedulerBar() {
    const job = app.scheduler?.running_job;
    const bar = $("running-job-bar");
    const tabBadge = $("rail-badge-skills");

    if (!job) {
      bar.hidden = true;
      tabBadge.hidden = true;
      return;
    }
    bar.hidden = false;
    tabBadge.hidden = false;
    $("running-job-name").textContent = job.skill_name || job.skill_label || job.label || job.skill_id || "任务执行中";
    const metaParts = [];
    if (job.pid) metaParts.push(`PID ${job.pid}`);
    if (job.elapsed_s != null) metaParts.push(`${Math.round(Number(job.elapsed_s))}s`);
    $("running-job-meta").textContent = metaParts.join(" · ") || "互斥锁生效";
    $("btn-stop-job").disabled = !(!app.operatorAuthEnabled || app.unlocked);
  }

  function getSkillParamsSchema(skill) {
    const raw = skill.params || skill.parameters || [];
    if (Array.isArray(raw)) return raw;
    if (raw && typeof raw === "object") {
      return Object.entries(raw).map(([name, spec]) =>
        Object.assign({ name }, spec && typeof spec === "object" ? spec : { default: spec })
      );
    }
    return [];
  }

  function renderSkills() {
    const container = $("skills-list");
    if (!app.skills.length) {
      container.innerHTML = '<div class="empty-inline">暂无已注册技能（可在后端 skills.json 声明添加）</div>';
      return;
    }

    const unlocked = !app.operatorAuthEnabled || app.unlocked;
    const runningJob = app.scheduler?.running_job;
    const runningSkillId = runningJob?.skill_id || runningJob?.id || null;

    container.innerHTML = "";
    app.skills.forEach((skill) => {
      const skillId = skill.id || skill.skill_id || skill.name;
      const enabled = skill.enabled !== false;
      const requiresHw = Boolean(skill.requires_real_hardware);
      const needsPreflight = Boolean(skill.preflight_required || skill.requires_preflight);
      const isThisRunning = Boolean(runningSkillId && runningSkillId === skillId);
      const anyRunning = Boolean(runningSkillId);

      if (!app.skillDrafts[skillId]) {
        app.skillDrafts[skillId] = { params: {}, preflightConfirmed: !needsPreflight };
      }
      const draft = app.skillDrafts[skillId];
      const paramSpecs = getSkillParamsSchema(skill);

      const card = document.createElement("article");
      card.className = `skill-card${!enabled ? " is-disabled" : ""}${isThisRunning ? " is-running" : ""}`;

      const badges = [];
      const customBadge = skill.badge;
      const risk = (skill.risk_level || "").toLowerCase();
      if (!enabled && requiresHw) {
        badges.push(`<span class="skill-badge is-hw">${escapeHtml(customBadge || "需真机开机解锁")}</span>`);
      } else if (!enabled) {
        badges.push(`<span class="skill-badge">${escapeHtml(customBadge || "已禁用")}</span>`);
      } else if (requiresHw || risk === "hardware") {
        badges.push(`<span class="skill-badge is-hw">${escapeHtml(customBadge || "真机技能")}</span>`);
      } else {
        badges.push(`<span class="skill-badge is-safe">${escapeHtml(customBadge || "安全演练")}</span>`);
      }

      const displayName = skill.name || skill.label || skill.title || skillId;
      const descText = skill.description || skill.disabled_reason || "声明式泛化技能";
      card.innerHTML = `
        <div class="skill-head">
          <div style="min-width:0">
            <h4 class="skill-name">${escapeHtml(displayName)}</h4>
            <p class="skill-desc" title="${escapeHtml(descText)}">${escapeHtml(descText)}</p>
          </div>
          <div class="skill-tags">${badges.join("")}</div>
        </div>`;

      const paramsOpen = Boolean(app.skillParamsOpen[skillId]);
      let paramsWrap = null;
      if (paramSpecs.length > 0) {
        paramsWrap = document.createElement("div");
        paramsWrap.className = "skill-params";
        paramsWrap.hidden = !paramsOpen;
        paramSpecs.forEach((spec) => {
          const key = spec.name || spec.key;
          if (!key) return;
          if (draft.params[key] === undefined) {
            draft.params[key] = spec.default !== undefined ? spec.default : (spec.type === "boolean" ? false : "");
          }
          const field = document.createElement("label");
          const pType = (spec.type || (Array.isArray(spec.choices || spec.options) ? "select" : "string")).toLowerCase();
          field.className = `param-field${pType === "boolean" || pType === "bool" ? " is-bool" : ""}`;
          const labelSpan = document.createElement("span");
          labelSpan.textContent = spec.label || key;
          field.appendChild(labelSpan);

          const disabled = !enabled || !unlocked || anyRunning;
          if (pType === "select" || Array.isArray(spec.choices || spec.options)) {
            const sel = document.createElement("select");
            sel.disabled = disabled;
            (spec.choices || spec.options || []).forEach((opt) => {
              const o = document.createElement("option");
              const val = typeof opt === "object" ? opt.value : opt;
              const txt = typeof opt === "object" ? (opt.label || opt.value) : opt;
              o.value = String(val);
              o.textContent = String(txt);
              if (String(draft.params[key]) === String(val)) o.selected = true;
              sel.appendChild(o);
            });
            sel.addEventListener("change", () => { draft.params[key] = sel.value; });
            field.appendChild(sel);
          } else if (pType === "boolean" || pType === "bool") {
            const chk = document.createElement("input");
            chk.type = "checkbox";
            chk.className = "switch-input";
            chk.checked = Boolean(draft.params[key]);
            chk.disabled = disabled;
            chk.addEventListener("change", () => { draft.params[key] = chk.checked; });
            field.appendChild(chk);
          } else if (pType === "number" || pType === "int" || pType === "integer" || pType === "float") {
            const inp = document.createElement("input");
            inp.type = "number";
            if (spec.min !== undefined) inp.min = String(spec.min);
            if (spec.max !== undefined) inp.max = String(spec.max);
            if (spec.step !== undefined) inp.step = String(spec.step);
            else if (pType === "float" || pType === "number") inp.step = "any";
            inp.value = draft.params[key] !== "" && draft.params[key] != null ? String(draft.params[key]) : "";
            inp.disabled = disabled;
            inp.addEventListener("input", () => {
              const num = Number(inp.value);
              draft.params[key] = Number.isFinite(num) ? num : spec.default;
            });
            field.appendChild(inp);
          } else {
            const inp = document.createElement("input");
            inp.type = "text";
            inp.value = String(draft.params[key] ?? "");
            inp.placeholder = spec.placeholder || "";
            inp.disabled = disabled;
            inp.addEventListener("input", () => { draft.params[key] = inp.value; });
            field.appendChild(inp);
          }
          paramsWrap.appendChild(field);
        });
        card.appendChild(paramsWrap);
      }

      const foot = document.createElement("div");
      foot.className = "skill-foot";

      const footLeft = document.createElement("div");
      footLeft.className = "skill-foot-left";

      if (paramSpecs.length > 0 && paramsWrap) {
        const toggleBtn = document.createElement("button");
        toggleBtn.type = "button";
        toggleBtn.className = "skill-params-toggle";
        toggleBtn.setAttribute("aria-expanded", paramsOpen ? "true" : "false");
        toggleBtn.textContent = paramsOpen ? `⚙ 参数 ▴` : `⚙ 参数 (${paramSpecs.length})`;
        toggleBtn.addEventListener("click", () => {
          const next = !app.skillParamsOpen[skillId];
          app.skillParamsOpen[skillId] = next;
          paramsWrap.hidden = !next;
          toggleBtn.setAttribute("aria-expanded", next ? "true" : "false");
          toggleBtn.textContent = next ? `⚙ 参数 ▴` : `⚙ 参数 (${paramSpecs.length})`;
        });
        footLeft.appendChild(toggleBtn);
      }

      if (needsPreflight && enabled) {
        const chkWrap = document.createElement("label");
        chkWrap.className = "preflight-check";
        const chk = document.createElement("input");
        chk.type = "checkbox";
        chk.checked = Boolean(draft.preflightConfirmed);
        chk.disabled = !unlocked || anyRunning;
        chk.addEventListener("change", () => { draft.preflightConfirmed = chk.checked; });
        chkWrap.appendChild(chk);
        chkWrap.appendChild(document.createTextNode("已预检"));
        footLeft.appendChild(chkWrap);
      } else {
        const note = document.createElement("span");
        note.className = "panel-hint";
        note.textContent = !enabled
          ? (skill.disabled_reason ? "需真机解锁" : "未启用")
          : (isThisRunning ? "运行中" : (unlocked ? "就绪" : "需解锁"));
        footLeft.appendChild(note);
      }
      foot.appendChild(footLeft);

      if (isThisRunning) {
        const stopBtn = document.createElement("button");
        stopBtn.type = "button";
        stopBtn.className = "btn-warn btn-xs";
        stopBtn.textContent = "停止任务";
        stopBtn.disabled = !unlocked;
        stopBtn.addEventListener("click", handleStopJob);
        foot.appendChild(stopBtn);
      } else {
        const runBtn = document.createElement("button");
        runBtn.type = "button";
        runBtn.className = "btn-primary btn-xs";
        runBtn.textContent = !enabled ? "未启用" : (anyRunning ? "互斥锁定" : "启动技能");
        runBtn.disabled = !enabled || !unlocked || anyRunning;
        runBtn.addEventListener("click", () => handleRunSkill(skillId, draft, needsPreflight));
        foot.appendChild(runBtn);
      }

      card.appendChild(foot);
      container.appendChild(card);
    });
  }

  async function handleRunSkill(skillId, draft, needsPreflight) {
    if (needsPreflight && !draft.preflightConfirmed) {
      showToast("请先勾选「已确认前置安全预检」", "warn");
      return;
    }
    try {
      const res = await apiFetch("/api/control/run", {
        method: "POST",
        body: {
          skill_id: skillId,
          params: draft.params || {},
          preflight_confirmed: Boolean(draft.preflightConfirmed),
        },
      });
      showToast(res.message || `技能 ${skillId} 已启动`, "ok");
      await Promise.all([fetchLiveState(), loadSkills()]);
    } catch (err) {
      if (err.status === 403) {
        showToast(err.message || "操控鉴权失败，请重新验证口令", "error");
        openModal("modal-unlock");
      } else if (err.status === 409) {
        showToast(err.message || "已有任务在运行，全局互斥锁已拦截重复启动", "warn");
      } else {
        showToast(err.message || "启动技能失败", "error");
      }
      await loadSkills();
    }
  }

  async function handleStopJob() {
    try {
      const res = await apiFetch("/api/control/stop", { method: "POST", body: {} });
      showToast(res.message || "已发送优雅停止指令", "info");
      await Promise.all([fetchLiveState(), loadSkills()]);
    } catch (err) {
      showToast(err.message || "停止任务失败", "error");
    }
  }

  async function triggerEstop(overrideToken = null) {
    clearBrainAudioQueue();
    await stopMicCapture(false);
    const headers = {};
    const tok = overrideToken !== null ? overrideToken : app.operatorToken;
    if (tok) headers["X-Hub-Operator-Token"] = tok;
    const res = await apiFetch("/api/control/estop", {
      method: "POST",
      headers,
      body: { reason: "操控台手动触发最高优先级紧急停止 E-STOP" },
    });
    if (overrideToken) {
      app.operatorToken = overrideToken;
      app.unlocked = true;
      try { sessionStorage.setItem(STORAGE_TOKEN, overrideToken); } catch (_) {}
      updateLockUi();
    }
    app.dismissedEstopKey = null;
    app.dismissedFaultKey = null;
    app.scheduler = Object.assign({}, app.scheduler, res.scheduler || {}, { estop_active: true });
    if (res.event) {
      appendLiveEvent(res.event);
    } else {
      renderLiveFromState();
    }
    showToast(res.message || "紧急停止 E-STOP 已执行！", "error", 5000);
    await Promise.all([fetchLiveState(), loadSkills(), fetchBrainStatus()]);
  }

  // ==========================================================================
  // AI 视觉语音大脑状态与双边对话流渲染（Tab 1）
  // ==========================================================================
  async function fetchBrainStatus() {
    try {
      const data = await apiFetch("/api/brain/status");
      app.brain = Object.assign({}, app.brain, data);
      renderBrainState();
    } catch (_) {}
  }

  function syncBrainChannels(channels) {
    const sel = $("brain-channel-select");
    if (!sel) return;
    const names = channels.length ? channels.map((c) => c.name) : ["head"];
    const prev = (app.brain && app.brain.running && app.brain.channel) ? app.brain.channel : (sel.value || app.brain.channel || names[0]);
    const currentOpts = Array.from(sel.options).map((o) => o.value);
    if (JSON.stringify(currentOpts) !== JSON.stringify(names)) {
      sel.innerHTML = names.map((n) => `<option value="${escapeHtml(n)}">${escapeHtml(n)}</option>`).join("");
    }
    sel.value = names.includes(prev) ? prev : names[0];
  }

  const OPENAI_MODELS = ["gpt-4o-mini", "gpt-4o", "gpt-4.1-mini", "gpt-4.1"];
  const GEMINI_MODELS = [
    "gemini-2.5-flash-native-audio-preview",
    "gemini-3.8-live",
    "gemini-4-live",
    "gemini-robotics-er-2-streaming-preview",
  ];
  const LOCAL_MODELS = ["llava-ov-2.5-9b-fp8", "qwen2.5-vl"];

  function syncBrainModelOptions(provider, currentModel) {
    const sel = $("brain-model-select");
    if (!sel) return;
    const isLocal =
      provider === "local_openai" ||
      provider === "local_streaming" ||
      provider === "local_ov25_openai" ||
      provider === "local_ov25_streaming";
    const list =
      provider === "openai"
        ? OPENAI_MODELS.slice()
        : isLocal
          ? LOCAL_MODELS.slice()
          : GEMINI_MODELS.slice();
    if (currentModel && !list.includes(currentModel)) {
      list.unshift(currentModel);
    }
    const existing = Array.from(sel.options).map((o) => o.value);
    if (JSON.stringify(existing) !== JSON.stringify(list)) {
      sel.innerHTML = list.map((m) => `<option value="${escapeHtml(m)}">${escapeHtml(m)}</option>`).join("");
    }
    if (currentModel && list.includes(currentModel)) {
      sel.value = currentModel;
    } else if (list.length && !list.includes(sel.value)) {
      sel.value = list[0];
    }
  }

  function renderBrainState() {
    const b = app.brain || {};
    const unlocked = !app.operatorAuthEnabled || app.unlocked;
    const geminiKeyConfigured = b.api_key_configured !== false;
    const openaiKeyConfigured = Boolean(b.openai_api_key_configured);
    const running = Boolean(b.running);
    const configuredProv = b.configured_provider || b.provider || "gemini_live";
    const activeProv = b.provider || configuredProv;
    const localConfigured = Boolean(b.local_endpoint_configured);
    const isLocalProv = (p) =>
      p === "local_openai" ||
      p === "local_streaming" ||
      p === "local_ov25_openai" ||
      p === "local_ov25_streaming";
    const isLocalPreferred = isLocalProv(configuredProv) || configuredProv === "auto";
    const isLocalActive = isLocalProv(activeProv);
    const fallbackActive = Boolean(b.fallback_active);

    if (!running && app.voice.micMode !== "off") {
      stopMicCapture(false);
    }

    // 同步引擎与模型下拉（未聚焦时）
    const provSel = $("brain-provider-select");
    if (provSel && document.activeElement !== provSel) {
      const uiProv =
        configuredProv === "local_ov25_openai"
          ? "local_openai"
          : configuredProv === "local_ov25_streaming"
            ? "local_streaming"
            : configuredProv;
      if (Array.from(provSel.options).some((o) => o.value === uiProv)) {
        provSel.value = uiProv;
      }
    }
    const cfgBtn = $("btn-brain-provider-cfg");
    if (cfgBtn) {
      cfgBtn.dataset.configured = localConfigured || openaiKeyConfigured ? "true" : "false";
      const epParts = [];
      if (b.local_endpoint) epParts.push(`VLM: ${b.local_endpoint}`);
      if (b.local_asr_endpoint) epParts.push(`ASR: ${b.local_asr_endpoint}`);
      if (b.openai_base_url && configuredProv === "openai") epParts.push(`OpenAI: ${b.openai_base_url}`);
      cfgBtn.title = epParts.length
        ? `视觉大脑端点已配置（${epParts.join(" | ")}），点击修改或重测`
        : "配置 OpenAI / 本地 VLM 与 ASR 端点";
    }
    syncBrainModelOptions(running ? activeProv : configuredProv, b.model);

    // 状态胶囊与提示条
    const statusPill = $("brain-status-pill");
    const noticeEl = $("brain-key-notice");
    if (running) {
      if (fallbackActive) {
        statusPill.dataset.state = "fallback";
        statusPill.textContent = `已回退 ${activeProv}`;
      } else if (activeProv === "openai") {
        statusPill.dataset.state = "running";
        statusPill.textContent = "OpenAI 监督中";
      } else if (isLocalActive) {
        statusPill.dataset.state = "local";
        statusPill.textContent = "本地视觉监督中";
      } else {
        statusPill.dataset.state = "running";
        statusPill.textContent = "实时监督中";
      }
    } else if (configuredProv === "openai" && openaiKeyConfigured) {
      statusPill.dataset.state = "idle";
      statusPill.textContent = "OpenAI 就绪";
    } else if (configuredProv === "openai" && !openaiKeyConfigured) {
      statusPill.dataset.state = "nokey";
      statusPill.textContent = "待配 OpenAI Key";
    } else if (isLocalPreferred && localConfigured) {
      statusPill.dataset.state = "local";
      statusPill.textContent = b.asr_configured ? "本地+语音就绪" : "本地端点就绪";
    } else if (isLocalProv(configuredProv) && !localConfigured) {
      statusPill.dataset.state = "nokey";
      statusPill.textContent = "待配本地端点";
    } else if (!geminiKeyConfigured && !openaiKeyConfigured) {
      statusPill.dataset.state = "nokey";
      statusPill.textContent = "未配置 Key";
    } else {
      statusPill.dataset.state = "idle";
      statusPill.textContent = "待机";
    }

    if (fallbackActive && b.fallback_reason) {
      noticeEl.hidden = false;
      noticeEl.textContent = `本地端点暂不可达，已自动回退：${b.fallback_reason}`;
    } else if (configuredProv === "openai" && !openaiKeyConfigured) {
      noticeEl.hidden = false;
      noticeEl.innerHTML = "未检测到 <code>OPENAI_API_KEY</code>：请在启动终端设置后重启，或点 <code>⚙</code> 切换本地 Ollama / vLLM。";
    } else if (isLocalProv(configuredProv) && !localConfigured) {
      noticeEl.hidden = false;
      noticeEl.innerHTML = "尚未配置本地视觉端点：请点击上方 <code>⚙</code> 填入本机 vLLM / Ollama 端点地址。";
    } else if (!geminiKeyConfigured && !openaiKeyConfigured && !(isLocalPreferred && localConfigured)) {
      noticeEl.hidden = false;
      noticeEl.innerHTML = "未检测到 <code>OPENAI_API_KEY</code> 或 <code>GEMINI_API_KEY</code>：可切为「本地 OpenAI」并点 <code>⚙</code> 连接本地模型。";
    } else {
      noticeEl.hidden = true;
    }

    $("rail-badge-brain").hidden = !running;
    $("btn-brain-start").disabled = running || !unlocked;
    $("btn-brain-stop").disabled = !running || !unlocked;
    $("btn-brain-send").disabled = !running || !unlocked;
    $("btn-brain-interrupt").disabled = !running || !unlocked;
    updateVoiceUi();

    // 紧凑延迟胶囊：本地模式优先直观展示 ASR + 9B 提速耗时
    const latObj = b.latencies && typeof b.latencies === "object" && !Array.isArray(b.latencies) ? b.latencies : {};
    const asrMs = Number.isFinite(Number(latObj.asr_ms_p50)) && latObj.asr_ms_p50 != null ? Math.round(Number(latObj.asr_ms_p50)) : null;
    const firstMs = Number.isFinite(Number(latObj.first_response_ms_p50)) && latObj.first_response_ms_p50 != null ? Math.round(Number(latObj.first_response_ms_p50)) : null;
    const tpsVal = Number.isFinite(Number(latObj.decode_tps_p50)) && latObj.decode_tps_p50 != null ? Number(latObj.decode_tps_p50).toFixed(0) : null;

    let latVal = b.last_latency_ms;
    if (latVal == null && b.latencies) {
      if (Array.isArray(b.latencies)) {
        const nums = b.latencies.filter((x) => Number.isFinite(Number(x)));
        latVal = nums.length ? nums[nums.length - 1] : null;
      } else {
        const samples = Array.isArray(latObj.samples_ms) ? latObj.samples_ms : [];
        latVal = latObj.first_response_ms_p50 ?? latObj.tool_call_ms_p50 ?? samples[samples.length - 1] ?? latObj.connect_ms;
      }
    }

    const latEl = $("brain-latency");
    if ((isLocalActive || asrMs != null) && (asrMs != null || firstMs != null)) {
      const compactParts = [];
      if (asrMs != null) compactParts.push(`ASR ${asrMs}ms`);
      if (firstMs != null) compactParts.push(`9B ${firstMs}ms`);
      else if (tpsVal != null) compactParts.push(`${tpsVal}t/s`);
      latEl.textContent = compactParts.join(" · ");
      const tipParts = [...compactParts];
      if (tpsVal != null) tipParts.push(`解码 ${tpsVal} tok/s`);
      if (running && b.remaining_seconds != null) {
        tipParts.push(b.idle_keepalive ? `空闲倒计时 ${Math.round(Number(b.remaining_seconds))}s（活跃自动续期）` : `剩余 ${Math.round(Number(b.remaining_seconds))}s`);
      }
      latEl.title = tipParts.join(" | ");
    } else {
      const latParts = [];
      if (running && b.reconnecting) {
        latParts.push("无感续接中");
      } else if (running && b.remaining_seconds != null) {
        latParts.push(`余 ${Math.round(Number(b.remaining_seconds))}s`);
      }
      latParts.push(latVal != null ? `延迟 ${Math.round(Number(latVal))} ms` : "延迟 —");
      latEl.textContent = latParts.join(" · ");
      latEl.title = running && b.idle_keepalive
        ? `${latEl.textContent} | 空闲自动休眠已启用（持续对话或任务运行期间自动续期）`
        : latEl.textContent;
    }

    // 本地模式下基于递增 seq 去重自动中文 TTS 播报
    syncBrowserTtsTranscripts(b);

    // 双边实时对话流：我: / AI: + [工具·放行/拦截]
    const items = [];
    (Array.isArray(b.recent_transcripts) ? b.recent_transcripts : []).forEach((t, idx) => {
      if (typeof t === "string") {
        items.push({ kind: "say", isUser: false, role: "AI", text: t, ts: idx, tsDisplay: "" });
      } else if (t && typeof t === "object") {
        const isUser = t.role === "user";
        const roleLabel = isUser ? (t.source === "voice" ? "我 · 语音" : "我") : "AI";
        items.push({
          kind: "say",
          isUser,
          role: roleLabel,
          text: t.text || t.content || t.message || "",
          ts: Number(t.ts) || idx,
          tsDisplay: t.ts || t.time || t.timestamp || "",
        });
      }
    });

    (Array.isArray(b.recent_actions) ? b.recent_actions : []).forEach((a, idx) => {
      if (!a || typeof a !== "object") return;
      const allowed = a.allowed !== false && a.blocked !== true && a.verdict !== "blocked";
      const argsObj = a.safe_args || a.args;
      const parts = [];
      if (a.guard_note) parts.push(a.guard_note);
      if (argsObj && typeof argsObj === "object" && Object.keys(argsObj).length) {
        parts.push(JSON.stringify(argsObj));
      }
      items.push({
        kind: "action",
        allowed,
        name: a.tool || a.name || a.action || "工具调用",
        text: a.summary || a.reason || parts.join(" · "),
        ts: Number(a.ts) || (1000 + idx),
        tsDisplay: a.ts || a.time || a.timestamp || "",
      });
    });
    items.sort((a, c) => (a.ts || 0) - (c.ts || 0));

    const feed = $("brain-feed");
    if (!items.length) {
      feed.innerHTML = '<div class="empty-inline">启动 AI 大脑后，可点击「持续对话」/「按住说话」或输入指令；双边字幕与安全护栏放行/拦截记录将在此实时滚动。</div>';
    } else {
      feed.innerHTML = items
        .slice(-24)
        .map((it) => {
          if (it.kind === "action") {
            const cls = it.allowed ? "is-allow" : "is-block";
            const badge = it.allowed ? "工具·放行" : "工具·拦截";
            return `
              <div class="brain-msg">
                <div class="brain-msg-head">
                  <span class="guard-pill ${cls}">[${badge}] ${escapeHtml(it.name)}</span>
                  <span class="tabular">${escapeHtml(formatTime(it.tsDisplay))}</span>
                </div>
                <div>${escapeHtml(it.text || "已完成安全护栏校验")}</div>
              </div>`;
          }
          const badgeCls = it.isUser ? "is-user" : "is-say";
          return `
            <div class="brain-msg ${it.isUser ? "is-user" : ""}">
              <div class="brain-msg-head">
                <span class="guard-pill ${badgeCls}">${escapeHtml(it.role)}</span>
                <span class="tabular">${escapeHtml(formatTime(it.tsDisplay))}</span>
              </div>
              <div>${escapeHtml(it.text)}</div>
            </div>`;
        })
        .join("");
      feed.scrollTop = feed.scrollHeight;
    }

    const presentBanner = $("present-brain-banner");
    if (app.mode === "present" && running) {
      presentBanner.hidden = false;
      $("present-brain-model").textContent = `${b.model || "gemini-live"} · ${b.channel || "head"}`;
      const lastAi = [...items].reverse().find((x) => x.kind === "say" && !x.isUser);
      $("present-brain-text").textContent = lastAi?.text || "实时视听监督中，等待最新播报…";
    } else {
      presentBanner.hidden = true;
    }
  }

  // ==========================================================================
  // V3 实时闭环微调条渲染与交互 (/api/live/control_delta)
  // ==========================================================================
  function fmtSigned(val, decimals = 1) {
    const n = Number(val) || 0;
    const abs = Math.abs(n) < 1e-6 ? 0 : n;
    const prefix = abs > 0 ? "+" : "";
    return `${prefix}${abs.toFixed(decimals)}`;
  }

  const PHASE_LABELS = {
    align: "空中对嘴",
    blend: "融合注奶",
    heart: "压低推心",
    fast_cut: "快切流",
    hold: "悬停等待",
  };

  function renderControlDelta(flash = false) {
    const d = app.controlDelta || {};
    const dx = Number(d.dx_mm) || 0;
    const dy = Number(d.dy_mm) || 0;
    const dz = Number(d.dz_mm) || 0;
    const deg = Number(d.delta_deg) || 0;
    const phase = d.phase_override || "";
    const hasAny = Math.abs(dx) > 1e-4 || Math.abs(dy) > 1e-4 || Math.abs(dz) > 1e-4 || Math.abs(deg) > 1e-4 || Boolean(phase);

    const dock = $("delta-dock");
    if (!dock) return;
    dock.dataset.active = hasAny ? "true" : "false";

    const setChip = (id, label, val, unit) => {
      const el = $(id);
      if (!el) return;
      const nz = Math.abs(val) > 1e-4;
      el.dataset.nonzero = nz ? "true" : "false";
      el.textContent = `${label} ${fmtSigned(val, 1)}${unit}`;
    };
    setChip("delta-dx", "ΔX", dx, "mm");
    setChip("delta-dy", "ΔY", dy, "mm");
    setChip("delta-dz", "ΔZ", dz, "mm");
    setChip("delta-deg", "Δ倾角", deg, "°");

    const phaseEl = $("delta-phase");
    if (phase) {
      phaseEl.hidden = false;
      phaseEl.textContent = PHASE_LABELS[phase] || phase;
    } else {
      phaseEl.hidden = true;
    }

    const srcEl = $("delta-source");
    if (d.last_source && hasAny) {
      srcEl.hidden = false;
      srcEl.textContent = String(d.last_source).startsWith("brain") ? "AI微调" : "手动";
      srcEl.title = d.last_reason || d.last_source;
    } else {
      srcEl.hidden = true;
    }

    const unlocked = !app.operatorAuthEnabled || app.unlocked;
    $("btn-delta-reset").disabled = !unlocked;
    document.querySelectorAll(".delta-nudge-btn").forEach((btn) => {
      btn.disabled = !unlocked;
    });

    if (flash) {
      dock.classList.remove("is-flash");
      void dock.offsetWidth;
      dock.classList.add("is-flash");
      if (app.deltaFlashTimer) window.clearTimeout(app.deltaFlashTimer);
      app.deltaFlashTimer = window.setTimeout(() => dock.classList.remove("is-flash"), 900);
    }
  }

  async function sendControlDelta(payload, successMsg) {
    try {
      const res = await apiFetch("/api/live/control_delta", {
        method: "POST",
        body: payload,
      });
      const next = res.control_delta || res;
      if (next && typeof next === "object") {
        app.controlDelta = Object.assign({}, app.controlDelta, next);
        if (app.liveState) app.liveState.control_delta = app.controlDelta;
        renderControlDelta(true);
      }
      if (successMsg) showToast(successMsg, "ok", 2200);
    } catch (err) {
      if (err.status === 403) {
        showToast("微调需先解锁操控口令", "warn");
        openModal("modal-unlock");
      } else {
        showToast(err.message || "下发实时微调失败", "error");
      }
    }
  }

  // ==========================================================================
  // 黑匣子 / 历史擂台 / 日志体检子视图
  // ==========================================================================
  async function loadBlackboxSessions() {
    try {
      const data = await apiFetch("/api/blackbox/sessions");
      const list = Array.isArray(data) ? data : (data.sessions || data.items || []);
      app.blackboxSessions = list;
      renderBlackboxList();
      if (list.length > 0 && !app.selectedBlackboxId) {
        const firstId = list[0].session_id || list[0].id;
        if (firstId) selectBlackboxSession(firstId);
      }
    } catch (err) {
      $("blackbox-session-list").innerHTML = `<div class="empty-inline">读取黑匣子失败：${escapeHtml(err.message)}</div>`;
    }
  }

  function renderBlackboxList() {
    const query = ($("blackbox-search")?.value || "").trim().toLowerCase();
    const list = app.blackboxSessions.filter((s) => {
      if (!query) return true;
      return `${s.task_name || ""} ${s.session_id || s.id || ""} ${s.source || ""}`.toLowerCase().includes(query);
    });
    $("blackbox-session-count").textContent = `${list.length} 条`;

    const wrap = $("blackbox-session-list");
    if (!list.length) {
      wrap.innerHTML = '<div class="empty-inline">暂无历史黑匣子归档</div>';
      return;
    }

    wrap.innerHTML = list
      .map((s) => {
        const sid = s.session_id || s.id;
        const active = sid === app.selectedBlackboxId;
        const hasAlert = Boolean(s.has_alert || (s.alert_count ?? s.alerts ?? 0) > 0);
        const alertTag = s.alert_level ? s.alert_level.toUpperCase() : "告警";
        return `
          <button type="button" class="bb-session-item ${active ? "is-active" : ""}" data-bb-id="${escapeHtml(sid)}">
            <div class="bb-item-title">
              <span>${escapeHtml(s.task_name || sid)}</span>
              <span style="display:inline-flex;gap:4px;">
                ${s.active ? '<span class="skill-badge is-safe">实时中</span>' : ""}
                ${hasAlert ? `<span class="skill-badge is-hw">${escapeHtml(alertTag)}</span>` : ""}
              </span>
            </div>
            <div class="bb-item-meta tabular">
              <span>${escapeHtml(s.source || "hub")}</span>
              <span>${s.event_count ?? 0} 事件 · ${s.snapshot_count ?? 0} 图</span>
              <span>${escapeHtml(formatDateTime(s.started_at || s.created_at || s.ts))}</span>
            </div>
          </button>`;
      })
      .join("");

    wrap.querySelectorAll(".bb-session-item").forEach((btn) => {
      btn.addEventListener("click", () => selectBlackboxSession(btn.dataset.bbId));
    });
  }

  async function selectBlackboxSession(sessionId) {
    app.selectedBlackboxId = sessionId;
    renderBlackboxList();
    try {
      const detail = await apiFetch(`/api/blackbox/session?id=${encodeURIComponent(sessionId)}`);
      app.blackboxDetail = detail;
      renderBlackboxDetail(detail, sessionId);
    } catch (err) {
      showToast(`读取黑匣子详情失败：${err.message}`, "error");
    }
  }

  function renderBlackboxDetail(detail, fallbackId) {
    $("blackbox-empty-card").hidden = true;
    $("blackbox-detail-content").hidden = false;

    const session = detail.session || detail;
    const sid = session.session_id || session.id || fallbackId;
    $("bb-detail-id").textContent = `BLACKBOX · ${sid}`;
    $("bb-detail-title").textContent = session.task_name || sid;

    const events = Array.isArray(detail.events) ? detail.events : [];
    const snapshots = normalizeSnapshots(detail.snapshots || [], sid);
    const steps = normalizeSteps(detail.steps, session);

    $("bb-summary-pills").innerHTML = [
      `<span class="chip-count">${escapeHtml(session.source || "hub")}</span>`,
      `<span class="chip-count tabular">${events.length} 事件</span>`,
      `<span class="chip-count tabular">${snapshots.length} 快照</span>`,
    ].join("");

    $("bb-steps-bar").innerHTML = steps.length
      ? steps.map((s) => `<span class="step-status-tag">${escapeHtml(s.label)} · ${escapeHtml(STEP_STATUS_TEXT[s.status] || s.status)}</span>`).join("")
      : '<span class="panel-hint">该会话无预设步骤清单</span>';

    const seriesMap = {};
    if (detail.metric_history && typeof detail.metric_history === "object") {
      Object.entries(detail.metric_history).forEach(([k, arr]) => {
        const values = extractSeriesValues(arr);
        if (values.length) seriesMap[k] = { label: k, unit: "", values };
      });
    }
    const keys = Object.keys(seriesMap);
    const sel = $("bb-metric-select");
    if (!keys.length) {
      sel.innerHTML = '<option value="">无历史指标序列</option>';
      $("bb-chart-wrap").innerHTML = '<div class="empty-inline">此黑匣子会话未记录数值指标曲线</div>';
    } else {
      sel.innerHTML = keys.map((k) => `<option value="${escapeHtml(k)}">${escapeHtml(seriesMap[k].label)}</option>`).join("");
      const draw = () => {
        const it = seriesMap[sel.value] || seriesMap[keys[0]];
        $("bb-chart-wrap").innerHTML = buildLineChartSvg(it.values, it.label, it.unit);
      };
      sel.onchange = draw;
      draw();
    }

    $("bb-snap-count").textContent = `${snapshots.length} 张`;
    const snapGrid = $("bb-snap-grid");
    if (!snapshots.length) {
      snapGrid.innerHTML = '<div class="empty-inline">无归档诊断快照</div>';
    } else {
      snapGrid.innerHTML = snapshots
        .map((s) => `
          <button type="button" class="bb-snap-card" data-snap-id="${escapeHtml(s.id)}">
            <img src="${escapeHtml(s.src)}" alt="${escapeHtml(s.tag)}">
            <div class="bb-snap-card-body"><strong>${escapeHtml(s.tag)}</strong><span>${escapeHtml(s.caption || formatTime(s.ts))}</span></div>
          </button>`)
        .join("");
      snapGrid.querySelectorAll(".bb-snap-card").forEach((btn) => {
        btn.addEventListener("click", () => openSnapshotsLightbox(snapshots, btn.dataset.snapId));
      });
    }

    $("bb-evt-count").textContent = `${events.length} 条`;
    const evtList = $("bb-events-list");
    evtList.innerHTML = events.length
      ? events
          .slice(-120)
          .reverse()
          .map((ev) => {
            const lvl = (ev.level || "info").toLowerCase();
            return `
              <div class="event-row" data-level="${escapeHtml(lvl)}">
                <span class="event-lvl">${escapeHtml(lvl)}</span>
                <div><div class="event-title">${escapeHtml(ev.title || ev.kind || "记录")}</div>${ev.reason ? `<div class="event-reason">${escapeHtml(ev.reason)}</div>` : ""}</div>
                <span class="event-time tabular">${escapeHtml(formatTime(ev.ts))}</span>
              </div>`;
          })
          .join("")
      : '<div class="empty-inline">无事件记录</div>';
  }

  function buildLineChartSvg(values, label, unit = "", xLabels = null) {
    if (!values || !values.length) return '<div class="empty-inline">暂无曲线数据</div>';
    const w = 680;
    const h = 180;
    const padL = 50;
    const padR = 16;
    const padT = 16;
    const padB = 26;
    const plotW = w - padL - padR;
    const plotH = h - padT - padB;
    const min = Math.min(...values);
    const max = Math.max(...values);
    const span = max - min || 1;
    const pts = values.map((v, i) => ({
      x: values.length === 1 ? padL + plotW / 2 : padL + (i / (values.length - 1)) * plotW,
      y: padT + plotH - ((v - min) / span) * plotH,
    }));
    const line = pts.map((p, i) => `${i === 0 ? "M" : "L"}${p.x.toFixed(1)},${p.y.toFixed(1)}`).join(" ");
    const area = `${line} L${pts[pts.length - 1].x.toFixed(1)},${padT + plotH} L${pts[0].x.toFixed(1)},${padT + plotH} Z`;
    const gridYs = [0, 0.5, 1].map((r) => ({ y: padT + plotH * r, val: max - span * r }));

    return `
      <svg viewBox="0 0 ${w} ${h}" width="100%" height="180" role="img" aria-label="${escapeHtml(label)}">
        ${gridYs.map((g) => `<line x1="${padL}" y1="${g.y.toFixed(1)}" x2="${w - padR}" y2="${g.y.toFixed(1)}" stroke="var(--border-subtle)" stroke-dasharray="3 4"/><text x="${padL - 8}" y="${(g.y + 4).toFixed(1)}" text-anchor="end" fill="var(--text-muted)" font-size="10" font-family="var(--font-mono)">${escapeHtml(formatNumber(g.val))}</text>`).join("")}
        <path d="${area}" fill="var(--accent-cyan)" fill-opacity="0.12"/>
        <path d="${line}" fill="none" stroke="var(--accent-cyan)" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/>
        <text x="${padL}" y="${h - 6}" fill="var(--text-secondary)" font-size="10.5">${escapeHtml(label)}${unit ? ` (${escapeHtml(unit)})` : ""} · 样本 ${values.length} 点 · 最新 ${escapeHtml(formatNumber(values[values.length - 1]))}</text>
        ${xLabels && xLabels.length ? `<text x="${w - padR}" y="${h - 6}" text-anchor="end" fill="var(--text-muted)" font-size="10" font-family="var(--font-mono)">${escapeHtml(xLabels[xLabels.length - 1])}</text>` : ""}
      </svg>`;
  }

  async function loadArenaRuns() {
    try {
      const data = await apiFetch("/api/legacy/arena/runs");
      app.arenaData = data;
      const runs = Array.isArray(data.runs) ? data.runs : [];
      if (!runs.length) {
        $("arena-empty-card").hidden = false;
        $("arena-content").hidden = true;
        $("arena-empty-title").textContent = "未扫描到历史擂台 judge*.json 评测局";
        return;
      }
      $("arena-empty-card").hidden = true;
      $("arena-content").hidden = false;
      const sel = $("arena-run-select");
      sel.innerHTML = runs
        .map((r, idx) => `<option value="${idx}">#${String(idx + 1).padStart(2, "0")} · ${escapeHtml(r.verdict || "UNKNOWN")} · seed ${escapeHtml(r.seed ?? "—")} (${r.passed ?? 0}/${Object.keys(r.gates || {}).length})</option>`)
        .join("");
      if (app.arenaRunIdx >= runs.length) app.arenaRunIdx = runs.length - 1;
      sel.value = String(app.arenaRunIdx);
      renderArenaRun(app.arenaRunIdx);
      renderArenaCrossChart();
    } catch (err) {
      $("arena-empty-card").hidden = false;
      $("arena-content").hidden = true;
      $("arena-empty-title").textContent = `加载历史擂台失败：${err.message}`;
    }
  }

  function stopArenaPlayback() {
    if (app.arenaTimer) {
      window.clearInterval(app.arenaTimer);
      app.arenaTimer = null;
    }
    $("btn-arena-play").textContent = "播放";
  }

  function renderArenaRun(idx) {
    stopArenaPlayback();
    const run = (app.arenaData?.runs || [])[idx];
    if (!run) return;
    app.arenaRunIdx = idx;
    app.arenaFrameIdx = 0;

    $("arena-verdict").dataset.verdict = run.verdict || "UNKNOWN";
    $("arena-verdict").textContent = run.verdict || "UNKNOWN";
    $("arena-run-title").textContent = run.id || `Run #${idx + 1}`;
    $("arena-run-meta").textContent = `Seed ${run.seed ?? "—"} · 仿真 ${formatNumber(run.sim_time_s)}s · ${run.total_actions ?? 0} 次动作`;

    const frames = Array.isArray(run.frames) ? run.frames : [];
    $("arena-scrubber").max = String(Math.max(0, frames.length - 1));
    $("arena-scrubber").value = "0";
    renderArenaFrame();

    const fm = run.final_metrics || {};
    const kpiDefs = [["peak_lift_mm", "峰值提离", "mm"], ["lift_mm", "终态离桌", "mm"], ["hold_dur_s", "悬停时间", "s"], ["max_force_n", "最大合力", "N"], ["final_contacts", "终态接触", "点"]];
    const kpis = kpiDefs.filter(([k]) => fm[k] != null);
    $("arena-kpi-row").innerHTML = kpis
      .map(([k, lbl, unit]) => `<div class="arena-kpi-card"><span>${escapeHtml(lbl)}</span><strong class="tabular">${escapeHtml(formatNumber(fm[k]))}${unit ? ` <small>${escapeHtml(unit)}</small>` : ""}</strong></div>`)
      .join("");

    const gateSpecs = app.arenaData?.gate_specs || {};
    const gates = run.gates || {};
    const gateKeys = Object.keys(gates);
    $("arena-gates-ratio").textContent = `${run.passed ?? 0} / ${gateKeys.length} 通过`;
    $("arena-gates-grid").innerHTML = gateKeys
      .map((gk) => {
        const spec = gateSpecs[gk] || [gk, gk, ""];
        const ok = gates[gk];
        return `<div class="gate-card" data-ok="${ok === true ? "true" : ok === false ? "false" : "none"}"><div class="gate-top"><span>${escapeHtml(spec[0] || gk)}</span><span>${ok === true ? "✓" : ok === false ? "✕" : "—"}</span></div><div class="gate-val tabular"><strong>${escapeHtml(formatNumber(fm[spec[1]]))}</strong><span class="panel-hint">${escapeHtml(spec[2] || "")}</span></div></div>`;
      })
      .join("");
  }

  function renderArenaFrame() {
    const run = (app.arenaData?.runs || [])[app.arenaRunIdx];
    const frames = run?.frames || [];
    const img = $("arena-frame-img");
    const noFrame = $("arena-no-frame");
    if (!frames.length) {
      img.hidden = true;
      noFrame.hidden = false;
      $("arena-frame-counter").textContent = "0 / 0";
      $("arena-action-pill").textContent = "无回放帧";
      return;
    }
    img.hidden = false;
    noFrame.hidden = true;
    const f = frames[Math.max(0, Math.min(app.arenaFrameIdx, frames.length - 1))];
    img.src = `/api/legacy/arena/frame?path=${encodeURIComponent(f.path)}`;
    $("arena-scrubber").value = String(app.arenaFrameIdx);
    $("arena-frame-counter").textContent = `${app.arenaFrameIdx + 1} / ${frames.length}`;
    $("arena-action-pill").textContent = `STEP ${f.step}${f.action ? ` · ${f.action}` : ""}`;
  }

  function renderArenaCrossChart() {
    const runs = app.arenaData?.runs || [];
    const metricKeys = new Set();
    runs.forEach((r) => Object.keys(r.final_metrics || {}).forEach((k) => { if (typeof r.final_metrics[k] === "number") metricKeys.add(k); }));
    const keys = Array.from(metricKeys);
    const sel = $("arena-metric-select");
    if (!keys.length) {
      sel.innerHTML = '<option value="">无数值指标</option>';
      $("arena-chart-wrap").innerHTML = '<div class="empty-inline">无可对比指标</div>';
      return;
    }
    const prev = sel.value;
    sel.innerHTML = keys.map((k) => `<option value="${escapeHtml(k)}">${escapeHtml(k)}</option>`).join("");
    if (keys.includes(prev)) sel.value = prev;
    const draw = () => {
      const k = sel.value || keys[0];
      const vals = runs.map((r) => Number(r.final_metrics?.[k])).filter((v) => Number.isFinite(v));
      $("arena-chart-wrap").innerHTML = buildLineChartSvg(vals, k, "", runs.map((_, i) => `#${i + 1}`));
    };
    sel.onchange = draw;
    draw();
  }

  async function loadLogFiles() {
    try {
      const data = await apiFetch("/api/legacy/log/files");
      const files = Array.isArray(data.files) ? data.files : [];
      $("log-file-select").innerHTML = '<option value="">从 logs/ 选取已有日志文件…</option>' +
        files.map((f) => `<option value="${escapeHtml(f)}">${escapeHtml(f)}</option>`).join("");
    } catch (err) {
      showToast(`读取本地日志目录失败：${err.message}`, "warn");
    }
  }

  async function parseLogRequest(payload) {
    $("log-report-status").textContent = "解析中…";
    try {
      const r = await apiFetch("/api/legacy/log/parse", { method: "POST", body: payload });
      $("log-report-status").textContent = `已解析 ${r.line_count ?? 0} 行`;
      const p = r.params || {};
      const air = r.air_servo || {};
      const d1 = r.dex1 || {};
      const stages = Array.isArray(r.stages) ? r.stages : [];
      const alerts = Array.isArray(r.alerts) ? r.alerts : [];
      $("log-report-body").innerHTML = `
        <div class="log-outcome-banner" data-outcome="${escapeHtml(r.outcome || "unknown")}">
          <div class="panel-kicker">OUTCOME · 退出码 ${escapeHtml(r.exit_code ?? "—")}</div>
          <strong style="font-size:14.5px;display:block;margin-top:2px;">${escapeHtml(r.outcome_label || r.outcome || "未知结局")}</strong>
          <span class="panel-hint tabular">总行数 ${r.line_count ?? 0} · 总耗时 ${r.total_duration_s != null ? r.total_duration_s + "s" : "无时间戳"}</span>
        </div>
        <div class="log-section-grid">
          <div class="log-card"><h4>运行配置参数</h4><div class="kv-list tabular">
            <div class="kv-row"><span>运行模式</span><strong>${escapeHtml(p.mode || "—")}</strong></div>
            <div class="kv-row"><span>任务配方</span><strong>${escapeHtml(p.pattern || "—")}</strong></div>
            <div class="kv-row"><span>空中视觉伺服</span><strong>${p.air_servo_enabled == null ? "—" : (p.air_servo_enabled ? "开启" : "关闭")}</strong></div>
            <div class="kv-row"><span>最小 3D 净空</span><strong>${p.precheck_min_clearance_3d_mm != null ? p.precheck_min_clearance_3d_mm + " mm" : "—"}</strong></div>
          </div></div>
          <div class="log-card"><h4>视觉对位 &amp; 夹爪闭环</h4><div class="kv-list tabular">
            <div class="kv-row"><span>初始视觉偏差</span><strong>${air.initial_offset_norm_mm != null ? air.initial_offset_norm_mm + " mm" : "—"}</strong></div>
            <div class="kv-row"><span>复拍残差</span><strong>${air.final_residual_mm != null ? air.final_residual_mm + " mm" : "—"}</strong></div>
            <div class="kv-row"><span>夹持确认</span><strong>${d1.clamp_confirmed == null ? "—" : (d1.clamp_confirmed ? "PASS" : "未确认")}</strong></div>
            <div class="kv-row"><span>闭环松爪放行</span><strong>${d1.pullout_gate_passed == null ? "—" : (d1.pullout_gate_passed ? `PASS (${d1.pullout_actual_mm}mm)` : `超时 (${d1.pullout_actual_mm}mm)`)}</strong></div>
          </div></div>
        </div>
        <div class="log-card"><h4>各阶段耗时明细 (${stages.length})</h4>
          ${stages.length ? `<div class="kv-list tabular">${stages.map((s) => `<div class="kv-row"><span>${escapeHtml(s.stage)} (L${s.start_line ?? "?"})</span><strong>${s.duration_s != null ? s.duration_s + " s" : "已触发"}</strong></div>`).join("")}</div>` : '<div class="empty-inline">无阶段标记</div>'}
        </div>
        <div class="log-card"><h4>异常与告警摘录 (${alerts.length})</h4>
          ${alerts.length ? `<div class="events-feed">${alerts.slice(0, 40).map((a) => `<div class="event-row" data-level="${a.level === "WARNING" ? "warn" : "error"}"><span class="event-lvl">${escapeHtml(a.level)}</span><div class="tabular" style="font-size:11px;word-break:break-all;">L${a.line}: ${escapeHtml(a.text)}</div></div>`).join("")}</div>` : '<div class="empty-inline">未检出异常告警行</div>'}
        </div>`;
    } catch (err) {
      $("log-report-status").textContent = "解析失败";
      $("log-report-body").innerHTML = `<div class="empty-block"><strong>日志解析失败</strong><span>${escapeHtml(err.message)}</span></div>`;
    }
  }

  // ==========================================================================
  // 后端连接、SSE 实时流（含 brain_audio / brain_audio_clear）与心跳
  // ==========================================================================
  function setLinkState(state, text, meta) {
    $("link-pill").dataset.state = state;
    $("link-text").textContent = text;
    if (meta !== undefined) $("link-meta").textContent = meta;
  }

  async function fetchHealth() {
    try {
      const h = await apiFetch("/api/health");
      app.operatorAuthEnabled = h.operator_auth_enabled !== false;
      $("hub-mode-badge").textContent = (h.mode || "HUB").toUpperCase();
      setLinkState("online", "链路正常", `:${h.port || location.port || 80}`);
      if (h.brain_status) app.brain = Object.assign({}, app.brain, h.brain_status);
      if (app.operatorToken && app.operatorAuthEnabled) {
        try {
          await apiFetch("/api/control/unlock", { method: "POST", body: { token: app.operatorToken } });
          app.unlocked = true;
        } catch (_) {
          app.unlocked = false;
          app.operatorToken = "";
          try { sessionStorage.removeItem(STORAGE_TOKEN); } catch (_) {}
        }
      }
      updateLockUi();
    } catch (_) {
      setLinkState("offline", "后端离线", "重连中");
    }
  }

  async function fetchLiveState() {
    try {
      const state = await apiFetch("/api/live/state");
      applyLiveState(state);
    } catch (_) {}
  }

  function applyVoiceUiAction(cmd) {
    if (!cmd || typeof cmd !== "object") return;
    const action = String(cmd.action || "").toLowerCase();
    const target = String(cmd.target || "").toLowerCase();
    let desc = "";

    if (action === "set_mode" && (target === "debug" || target === "present" || target === "ops")) {
      const normalizedMode = target === "ops" ? "debug" : target;
      applyMode(normalizedMode);
      desc = normalizedMode === "present" ? "已切至汇报大屏模式" : "已切回调试模式";
    } else if (action === "switch_view" && ["live", "blackbox", "arena", "logs"].includes(target)) {
      switchView(target);
      if (target === "live") {
        ensureVideoTilesHealthy("voice_switch_live");
        fetchLiveState();
      }
      const map = { live: "实时指挥舱", blackbox: "黑匣子复盘", arena: "历史擂台", logs: "日志体检" };
      desc = `已切换视图：${map[target] || target}`;
    } else if (action === "switch_rail_tab" && (target === "command" || target === "snapshots")) {
      switchRailTab(target);
      desc = target === "snapshots" ? "已切至诊断快照" : "已切至技能与大脑";
    } else if (action === "set_theme" && (target === "dark" || target === "light")) {
      applyTheme(target);
      desc = target === "light" ? "已切至实验室浅色" : "已切至深空暗黑";
    } else if (action === "focus_channel") {
      if (target === "all" || !target) {
        app.focusedChannel = null;
        desc = "已恢复全视角画面";
      } else if (app.channelTiles.has(target)) {
        app.focusedChannel = target;
        desc = `已聚焦放大相机：${target}`;
      } else {
        return;
      }
      const grid = $("video-grid");
      if (grid) grid.classList.toggle("has-focus", Boolean(app.focusedChannel));
      const resetBtn = $("btn-reset-focus");
      if (resetBtn) resetBtn.hidden = !app.focusedChannel;
      app.channelTiles.forEach((item, k) => {
        item.tile.classList.toggle("is-focused", app.focusedChannel === k);
      });
      ensureVideoTilesHealthy("voice_focus_channel");
      window.requestAnimationFrame(() => redrawAllCanvases());
    } else if (action === "refresh_streams") {
      const streamTarget = target || "all";
      const refreshed = reconnectAllVideoTiles("voice_refresh", { force: true, target: streamTarget });
      fetchLiveState();
      desc = streamTarget === "all"
        ? `已强制重连刷新全部实时画面（${refreshed} 路）`
        : `已强制刷新通道画面：${streamTarget}`;
    } else if (action === "toggle_hud") {
      if (target === "on") app.hudEnabled = true;
      else if (target === "off") app.hudEnabled = false;
      else app.hudEnabled = !app.hudEnabled;
      const hudBtn = $("btn-toggle-hud");
      if (hudBtn) {
        hudBtn.dataset.active = app.hudEnabled ? "true" : "false";
        hudBtn.textContent = app.hudEnabled ? tr("btn_hud_on", "HUD: ON") : tr("btn_hud_off", "HUD: OFF");
      }
      redrawAllCanvases();
      desc = app.hudEnabled ? "已开启画面 HUD 标注" : "已关闭画面 HUD 标注";
    } else if (action === "set_brain_channel" && target) {
      const sel = $("brain-channel-select");
      if (sel) {
        if (!Array.from(sel.options).some((o) => o.value === target)) {
          const opt = document.createElement("option");
          opt.value = target;
          opt.textContent = target;
          sel.appendChild(opt);
        }
        sel.value = target;
      }
      fetchLiveState();
      desc = `已切换监督视角至 ${target}`;
    } else if (action === "reset_delta") {
      desc = "已归零全部微调偏置";
    }

    if (desc) {
      showToast(`🤖 AI 大脑：${desc}`, "info", 2800);
    }
  }

  function connectSse() {
    if (app.sse) {
      try { app.sse.close(); } catch (_) {}
      app.sse = null;
    }
    if (app.sseReconnectTimer) {
      window.clearTimeout(app.sseReconnectTimer);
      app.sseReconnectTimer = null;
    }

    const es = new EventSource("/api/live/events");
    app.sse = es;

    es.onopen = () => {
      if (app.sse !== es) return;
      const isReconnect = app.sseEverConnected;
      app.sseEverConnected = true;
      app.sseConnected = true;
      app.sseRetryDelay = 1200;
      setLinkState("online", "实时同步", "SSE");
      if (isReconnect) {
        fetchHealth();
        fetchLiveState();
        loadSkills();
        reconnectAllVideoTiles("sse_reopen", { force: true });
      }
    };

    const handleSseMessage = (evtName, raw) => {
      if (!raw) return;
      try {
        const msg = JSON.parse(raw);
        if (evtName === "brain_audio") {
          enqueueBrainAudioChunk(msg);
          return;
        }
        if (evtName === "brain_audio_clear") {
          clearBrainAudioQueue();
          return;
        }
        if (evtName === "control_delta") {
          const d = msg.control_delta || msg;
          if (d && typeof d === "object") {
            app.controlDelta = Object.assign({}, app.controlDelta, d);
            if (app.liveState) app.liveState.control_delta = app.controlDelta;
            renderControlDelta(true);
          }
          return;
        }
        if (evtName === "ui_action") {
          applyVoiceUiAction(msg.ui_action || msg);
          return;
        }
        if (evtName === "brain") {
          app.brain = Object.assign({}, app.brain, msg.brain || msg);
          renderBrainState();
          return;
        }
        if (evtName === "scheduler") {
          app.scheduler = Object.assign({}, app.scheduler, msg.scheduler || msg);
          renderSchedulerBar();
          renderSkills();
          return;
        }
        if (evtName === "event") {
          appendLiveEvent(msg.event || msg);
          return;
        }
        if (evtName === "state_patch") {
          applyStatePatch(msg.patch || msg);
          return;
        }
        if (msg.state && typeof msg.state === "object") {
          applyLiveState(msg.state);
        } else {
          applyStatePatch(msg);
        }
      } catch (_) {}
    };

    es.onmessage = (ev) => handleSseMessage("message", ev.data);
    ["state_patch", "state", "event", "brain", "brain_audio", "brain_audio_clear", "control_delta", "scheduler", "ui_action"].forEach((evtName) => {
      es.addEventListener(evtName, (ev) => handleSseMessage(evtName, ev.data));
    });

    es.onerror = () => {
      if (app.sse !== es) return;
      app.sseConnected = false;
      try { es.close(); } catch (_) {}
      app.sse = null;
      if (app.sseReconnectTimer) {
        window.clearTimeout(app.sseReconnectTimer);
        app.sseReconnectTimer = null;
      }
      const jitter = Math.floor(Math.random() * 400);
      const waitMs = Math.min(app.sseRetryDelay, 10000) + jitter;
      setLinkState("connecting", "SSE 重连中", `${Math.max(1, Math.round(waitMs / 1000))}s`);
      app.sseReconnectTimer = window.setTimeout(() => {
        app.sseReconnectTimer = null;
        app.sseRetryDelay = Math.min(Math.round(app.sseRetryDelay * 1.6), 10000);
        connectSse();
      }, waitMs);
    };
  }

  async function performUnlock(token, opts = {}) {
    const clean = String(token || "").trim();
    if (!clean) {
      return { ok: false, error: tr("token_placeholder", "Enter operator token…") };
    }
    try {
      await apiFetch("/api/control/unlock", { method: "POST", body: { token: clean } });
      app.operatorToken = clean;
      app.unlocked = true;
      try { sessionStorage.setItem(STORAGE_TOKEN, clean); } catch (_) {}
      const inlineInput = $("inline-unlock-input");
      if (inlineInput) {
        inlineInput.value = "";
        inlineInput.classList.remove("is-error");
      }
      if (opts.fromModal) {
        closeModal("modal-unlock");
      }
      updateLockUi();
      showToast("操控模式已解锁：可调度技能、推本机摄像头及使用双向语音", "ok");
      return { ok: true };
    } catch (err) {
      return { ok: false, error: err.message || "口令校验未通过 (403)" };
    }
  }

  // ==========================================================================
  // 事件绑定与初始化
  // ==========================================================================
  function bindEvents() {
    document.querySelectorAll(".nav-tab").forEach((btn) => {
      btn.addEventListener("click", () => switchView(btn.dataset.view));
    });
    document.querySelectorAll("[data-set-mode]").forEach((btn) => {
      btn.addEventListener("click", () => applyMode(btn.dataset.setMode));
    });
    document.querySelectorAll(".rail-tab").forEach((btn) => {
      btn.addEventListener("click", () => switchRailTab(btn.dataset.railTab));
    });

    const expandBtn = $("btn-brain-expand");
    if (expandBtn) {
      expandBtn.addEventListener("click", () => {
        app.brainExpanded = !app.brainExpanded;
        const dock = $("brain-dock");
        if (dock) dock.classList.toggle("is-expanded", app.brainExpanded);
        expandBtn.setAttribute("aria-expanded", app.brainExpanded ? "true" : "false");
        expandBtn.textContent = app.brainExpanded ? "⤡" : "⤢";
        expandBtn.title = app.brainExpanded ? "收起对话字幕区（给技能留更多空间）" : "展开对话字幕区";
      });
    }

    $("btn-theme-toggle").addEventListener("click", () => {
      applyTheme(app.theme === "dark" ? "light" : "dark");
    });

    // 本机摄像头开关与设备切换
    $("btn-webcam-toggle").addEventListener("click", () => {
      if (app.webcam.active) stopLocalWebcam(true);
      else startLocalWebcam();
    });
    $("webcam-device-select").addEventListener("change", async (e) => {
      app.webcam.deviceId = e.target.value;
      if (app.webcam.active) {
        await stopLocalWebcam(false);
        await startLocalWebcam();
      }
    });
    const handlePageUnload = () => {
      if (app.webcam.active) stopLocalWebcam(false);
      if (app.voice.micMode !== "off") stopMicCapture(false);
      releaseAllLiveConnections();
    };
    window.addEventListener("beforeunload", handlePageUnload);
    window.addEventListener("pagehide", handlePageUnload);
    window.addEventListener("online", () => {
      if (!app.sseConnected) {
        app.sseRetryDelay = 1200;
        connectSse();
      }
    });
    document.addEventListener("visibilitychange", () => {
      if (document.hidden) {
        pauseBackgroundVideos();
      }
      // 切到其他标签页时主动保持语音通话 AudioContext 活跃，切回前台时自愈视频流
      if (app.voice.micMode !== "off" || app.brain?.running) {
        if (app.voice.playCtx && app.voice.playCtx.state === "suspended") {
          app.voice.playCtx.resume().catch(() => {});
        }
        if (app.voice.micCtx && app.voice.micCtx.state === "suspended") {
          app.voice.micCtx.resume().catch(() => {});
        }
      }
      if (!document.hidden && app.activeView === "live") {
        fetchLiveState();
        ensureVideoTilesHealthy("visibility_visible");
      }
    });

    // 观摩锁 / 操控解锁
    const openUnlock = () => {
      $("unlock-error").hidden = true;
      $("unlock-token-input").value = "";
      openModal("modal-unlock");
    };
    $("btn-lock-status").addEventListener("click", () => {
      if (!app.operatorAuthEnabled) {
        showToast("当前服务未开启操控口令校验，已开放操控权限", "info");
        return;
      }
      if (app.unlocked) {
        app.unlocked = false;
        app.operatorToken = "";
        try { sessionStorage.removeItem(STORAGE_TOKEN); } catch (_) {}
        stopMicCapture(false);
        if (app.webcam.active) stopLocalWebcam(true);
        updateLockUi();
        showToast("已切换回观摩只读模式", "info");
      } else {
        openUnlock();
      }
    });
    const btnSkillsUnlock = $("btn-skills-unlock");
    if (btnSkillsUnlock) btnSkillsUnlock.addEventListener("click", openUnlock);

    const inlineUnlockForm = $("inline-unlock-form");
    const inlineUnlockInput = $("inline-unlock-input");
    if (inlineUnlockInput) {
      inlineUnlockInput.addEventListener("input", () => inlineUnlockInput.classList.remove("is-error"));
    }
    if (inlineUnlockForm && inlineUnlockInput) {
      inlineUnlockForm.addEventListener("submit", async (e) => {
        e.preventDefault();
        const btn = $("btn-inline-unlock");
        if (btn) btn.disabled = true;
        try {
          const res = await performUnlock(inlineUnlockInput.value, { fromModal: false });
          if (!res.ok) {
            inlineUnlockInput.classList.add("is-error");
            inlineUnlockInput.focus();
            inlineUnlockInput.select();
            showToast(res.error || "口令校验未通过 (403)", "error");
          }
        } finally {
          if (btn) btn.disabled = false;
        }
      });
    }

    $("btn-standby-unlock").addEventListener("click", () => {
      switchRailTab("command");
      if (app.operatorAuthEnabled && !app.unlocked) openUnlock();
    });
    $("btn-standby-blackbox").addEventListener("click", () => switchView("blackbox"));

    $("unlock-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const errBox = $("unlock-error");
      const submitBtn = $("btn-unlock-submit");
      errBox.hidden = true;
      if (submitBtn) submitBtn.disabled = true;
      try {
        const res = await performUnlock($("unlock-token-input").value, { fromModal: true });
        if (!res.ok) {
          errBox.hidden = false;
          errBox.textContent = res.error || "口令校验未通过 (403)";
        }
      } finally {
        if (submitBtn) submitBtn.disabled = false;
      }
    });

    // 红色常驻急停按钮 E-STOP
    $("btn-estop").addEventListener("click", async () => {
      if (!app.operatorAuthEnabled || app.unlocked) {
        try {
          await triggerEstop();
        } catch (err) {
          showToast(`急停触发异常：${err.message}`, "error");
        }
      } else {
        $("estop-error").hidden = true;
        $("estop-token-input").value = "";
        openModal("modal-estop");
      }
    });
    $("estop-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const tok = $("estop-token-input").value.trim();
      const errBox = $("estop-error");
      errBox.hidden = true;
      try {
        await triggerEstop(tok || null);
        closeModal("modal-estop");
      } catch (err) {
        errBox.hidden = false;
        errBox.textContent = err.message || "急停鉴权失败，请核对口令";
      }
    });

    $("btn-dismiss-estop").addEventListener("click", () => {
      app.dismissedEstopKey = $("estop-banner").dataset.key || "dismissed";
      $("estop-banner").hidden = true;
    });
    $("btn-fault-dismiss").addEventListener("click", () => {
      app.dismissedFaultKey = $("fault-dossier").dataset.key || "dismissed";
      $("fault-dossier").hidden = true;
    });

    // 视频流手动重连、HUD 与聚焦复位
    const refreshVideoBtn = $("btn-refresh-video");
    if (refreshVideoBtn) {
      refreshVideoBtn.addEventListener("click", async () => {
        const cnt = reconnectAllVideoTiles("manual_refresh", { force: true });
        await fetchLiveState();
        showToast(cnt > 0 ? `已强制重连 ${cnt} 路实时视频流` : "已刷新实时状态（当前无在线推流）", "info", 2200);
      });
    }
    $("btn-toggle-hud").addEventListener("click", () => {
      app.hudEnabled = !app.hudEnabled;
      const btn = $("btn-toggle-hud");
      btn.dataset.active = app.hudEnabled ? "true" : "false";
      btn.textContent = app.hudEnabled ? tr("btn_hud_on", "HUD: ON") : tr("btn_hud_off", "HUD: OFF");
      redrawAllCanvases();
    });
    $("btn-reset-focus").addEventListener("click", () => {
      app.focusedChannel = null;
      $("video-grid").classList.remove("has-focus");
      $("btn-reset-focus").hidden = true;
      for (const item of app.channelTiles.values()) item.tile.classList.remove("is-focused");
      window.requestAnimationFrame(() => redrawAllCanvases());
    });

    // 技能刷新与优雅停止
    $("btn-refresh-skills").addEventListener("click", loadSkills);
    $("btn-stop-job").addEventListener("click", handleStopJob);

    // AI 大脑引擎热切换与端点配置弹窗
    const PROVIDER_PRESETS = {
      openai: { provider: "openai", url: "https://api.openai.com/v1", asr: "" },
      vllm: { provider: "local_openai", url: "http://127.0.0.1:8000", asr: "http://127.0.0.1:8020" },
      ollama: { provider: "local_openai", url: "http://127.0.0.1:11434/v1", asr: "" },
    };

    function formatProbeSummary(probe) {
      if (!probe || typeof probe !== "object") return "";
      const parts = [];
      if (probe.models && probe.models.length) {
        parts.push(`VLM 在线 (${Math.round(Number(probe.latency_ms) || 0)}ms)`);
      } else if (probe.ok) {
        parts.push(`VLM 连通 (${Math.round(Number(probe.latency_ms) || 0)}ms)`);
      } else if (probe.error) {
        parts.push(`VLM 未连通: ${probe.error}`);
      }
      if (probe.asr && typeof probe.asr === "object") {
        if (probe.asr.ok) {
          parts.push(`ASR 在线 (${Math.round(Number(probe.asr.latency_ms) || 0)}ms)`);
        } else {
          parts.push(`ASR 未连通: ${probe.asr.error || "不可达"}`);
        }
      }
      return parts.join(" · ");
    }

    async function applyBrainProviderConfig(payload, fromModal = false) {
      const unlocked = !app.operatorAuthEnabled || app.unlocked;
      if (!unlocked) {
        showToast("切换引擎或保存端点需先解锁操控口令", "warn");
        openModal("modal-unlock");
        return null;
      }
      cancelBrowserTts();
      const res = await apiFetch("/api/brain/provider", {
        method: "POST",
        body: Object.assign(
          {
            probe: true,
            restart_if_running: Boolean(app.brain?.running),
          },
          payload
        ),
      });
      if (res.brain) {
        app.brain = Object.assign({}, app.brain, res.brain);
        renderBrainState();
      }
      const probeMsg = formatProbeSummary(res.probe);
      if (!fromModal) {
        showToast(
          `引擎已切至 ${res.brain?.configured_provider || payload.provider}${probeMsg ? ` · ${probeMsg}` : ""}`,
          res.probe && res.probe.ok === false ? "warn" : "ok",
          4200
        );
      }
      return res;
    }

    $("brain-provider-select").addEventListener("change", async (e) => {
      const nextProv = e.target.value;
      syncBrainModelOptions(nextProv, null);
      if (!(!app.operatorAuthEnabled || app.unlocked)) {
        showToast("热切换引擎需先解锁操控口令", "warn");
        openModal("modal-unlock");
        return;
      }
      try {
        await applyBrainProviderConfig({ provider: nextProv }, false);
      } catch (err) {
        showToast(err.message || "切换引擎失败", "error");
        await fetchBrainStatus();
      }
    });

    const openProviderModal = () => {
      const b = app.brain || {};
      const selProv = $("brain-provider-select").value || b.configured_provider || "openai";
      $("provider-modal-select").value =
        selProv === "local_ov25_openai"
          ? "local_openai"
          : selProv === "local_ov25_streaming"
            ? "local_streaming"
            : selProv;
      $("provider-local-url").value =
        $("provider-modal-select").value === "openai"
          ? (b.openai_base_url || "https://api.openai.com/v1")
          : (b.local_endpoint || "");
      $("provider-asr-url").value = b.local_asr_endpoint || "";
      $("provider-error").hidden = true;
      $("provider-probe-result").hidden = true;
      openModal("modal-brain-provider");
    };
    $("btn-brain-provider-cfg").addEventListener("click", openProviderModal);

    document.querySelectorAll("[data-provider-preset]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const preset = PROVIDER_PRESETS[btn.dataset.providerPreset];
        if (!preset) return;
        $("provider-modal-select").value = preset.provider;
        $("provider-local-url").value = preset.url;
        $("provider-asr-url").value = preset.asr;
      });
    });

    $("provider-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const errBox = $("provider-error");
      const probeBox = $("provider-probe-result");
      const submitBtn = $("btn-provider-save");
      errBox.hidden = true;
      probeBox.hidden = true;
      submitBtn.disabled = true;
      submitBtn.textContent = "探测保存中…";
      try {
        const chosenProv = $("provider-modal-select").value;
        const urlVal = $("provider-local-url").value.trim();
        const cfgBody = {
          provider: chosenProv,
          local_asr_url: $("provider-asr-url").value.trim(),
        };
        if (chosenProv === "openai") {
          cfgBody.openai_base_url = urlVal || "https://api.openai.com/v1";
        } else {
          cfgBody.local_base_url = urlVal;
        }
        const res = await applyBrainProviderConfig(cfgBody, true);
        if (!res) return;
        const summary = formatProbeSummary(res.probe);
        probeBox.hidden = false;
        const allOk = !res.probe || (res.probe.ok !== false && (!res.probe.asr || res.probe.asr.ok !== false));
        probeBox.dataset.ok = allOk ? "true" : "false";
        probeBox.textContent = summary
          ? `已保存引擎配置（${res.brain?.configured_provider}）· 探测结果：${summary}`
          : `已保存引擎配置（${res.brain?.configured_provider}）`;
        showToast(allOk ? "引擎与端点已保存就绪" : "端点已保存（部分服务未连通，请检查提示）", allOk ? "ok" : "warn");
      } catch (err) {
        errBox.hidden = false;
        errBox.textContent = err.message || "保存端点配置失败";
      } finally {
        submitBtn.disabled = false;
        submitBtn.textContent = "保存并探测连通性";
      }
    });

    // AI 视觉大脑控制与双向语音
    const brainChSel = $("brain-channel-select");
    if (brainChSel) {
      brainChSel.addEventListener("change", async () => {
        const nextCh = brainChSel.value || "head";
        if (!app.brain?.running) return;
        const unlocked = !app.operatorAuthEnabled || app.unlocked;
        if (!unlocked) return;
        try {
          const res = await apiFetch("/api/brain/channel", {
            method: "POST",
            body: { channel: nextCh },
          });
          if (res && res.brain) {
            app.brain = Object.assign({}, app.brain, res.brain);
            renderBrainState();
          }
          showToast(`AI 视觉大脑已热切视角至 ${nextCh}（语音连接保持不断）`, "info", 2600);
        } catch (err) {
          showToast(err.message || "切换大脑视角失败", "warn");
        }
      });
    }
    $("btn-brain-start").addEventListener("click", async () => {
      ensurePlayContext();
      try {
        const res = await apiFetch("/api/brain/start", {
          method: "POST",
          body: {
            provider: $("brain-provider-select").value,
            model: $("brain-model-select").value,
            channel: $("brain-channel-select").value || "head",
            fps: 1.0,
          },
        });
        showToast(res.message || "AI 视觉大脑已启动", "ok");
        await fetchBrainStatus();
      } catch (err) {
        showToast(err.message || "启动 AI 视觉大脑失败", "error");
      }
    });
    $("btn-brain-stop").addEventListener("click", async () => {
      clearBrainAudioQueue();
      await stopMicCapture(false);
      try {
        const res = await apiFetch("/api/brain/stop", { method: "POST", body: {} });
        showToast(res.message || "AI 视觉大脑已停止", "info");
        await fetchBrainStatus();
      } catch (err) {
        showToast(err.message || "停止失败", "error");
      }
    });
    $("btn-mic-toggle").addEventListener("click", () => {
      if (app.voice.micMode === "continuous") stopMicCapture(true);
      else startMicCapture("continuous");
    });
    const pttBtn = $("btn-mic-ptt");
    pttBtn.addEventListener("pointerdown", (e) => {
      if (pttBtn.disabled) return;
      e.preventDefault();
      if (pttBtn.setPointerCapture) {
        try { pttBtn.setPointerCapture(e.pointerId); } catch (_) {}
      }
      startMicCapture("ptt");
    });
    const releasePtt = () => {
      if (app.voice.micMode === "ptt") stopMicCapture(true);
    };
    pttBtn.addEventListener("pointerup", releasePtt);
    pttBtn.addEventListener("pointercancel", releasePtt);

    $("btn-speaker-toggle").addEventListener("click", () => {
      app.voice.speakerEnabled = !app.voice.speakerEnabled;
      if (!app.voice.speakerEnabled) clearBrainAudioQueue();
      else ensurePlayContext();
      updateVoiceUi();
    });

    $("brain-cmd-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const input = $("brain-cmd-input");
      const text = input.value.trim();
      if (!text) return;
      ensurePlayContext();
      try {
        await apiFetch("/api/brain/command", { method: "POST", body: { text, interrupt: false } });
        input.value = "";
        showToast("已向活大脑发送指令", "ok");
        await fetchBrainStatus();
      } catch (err) {
        showToast(err.message || "发送指令失败", "error");
      }
    });
    $("btn-brain-interrupt").addEventListener("click", async () => {
      clearBrainAudioQueue();
      try {
        await apiFetch("/api/brain/command", {
          method: "POST",
          body: { text: "立即停止当前播报并保持安全待命", interrupt: true },
        });
        showToast("已毫秒级打断播报并下发暂停指令", "warn");
        await fetchBrainStatus();
      } catch (err) {
        showToast(err.message || "打断失败", "error");
      }
    });

    // V3 实时闭环微调快捷按钮与归零
    const NUDGE_PAYLOADS = {
      left: [{ dy_mm: 5, reason: "手动左移 5mm" }, "已下发左移 +5mm"],
      right: [{ dy_mm: -5, reason: "手动右移 5mm" }, "已下发右移 -5mm"],
      down: [{ dz_mm: -5, reason: "手动压低 5mm" }, "已下发压低 -5mm"],
      up: [{ dz_mm: 5, reason: "手动抬高 5mm" }, "已下发抬高 +5mm"],
      tilt: [{ delta_deg: -3, reason: "手动加大倾角 -3°" }, "已下发倾角 -3°"],
      fast_cut: [{ phase_override: "fast_cut", reason: "手动触发快切流收尾" }, "已触发快切流收尾"],
    };
    document.querySelectorAll(".delta-nudge-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        const spec = NUDGE_PAYLOADS[btn.dataset.nudge];
        if (spec) sendControlDelta(spec[0], spec[1]);
      });
    });
    $("btn-delta-reset").addEventListener("click", () => {
      sendControlDelta({ reset: true, reason: "操控台一键归零" }, "已归零全部实时微调偏置");
    });

    // 事件过滤
    document.querySelectorAll("[data-event-filter]").forEach((btn) => {
      btn.addEventListener("click", () => {
        app.eventFilter = btn.dataset.eventFilter;
        document.querySelectorAll("[data-event-filter]").forEach((b) => b.classList.toggle("is-active", b === btn));
        if (app.liveState) renderEventsFeed(app.liveState.events || []);
      });
    });

    // 黑匣子 / 擂台 / 日志事件
    $("btn-refresh-blackbox").addEventListener("click", loadBlackboxSessions);
    $("blackbox-search").addEventListener("input", renderBlackboxList);
    $("btn-refresh-arena").addEventListener("click", loadArenaRuns);
    $("arena-run-select").addEventListener("change", (e) => renderArenaRun(Number(e.target.value)));
    $("arena-scrubber").addEventListener("input", (e) => {
      stopArenaPlayback();
      app.arenaFrameIdx = Number(e.target.value);
      renderArenaFrame();
    });
    $("btn-arena-prev").addEventListener("click", () => {
      stopArenaPlayback();
      app.arenaFrameIdx = Math.max(0, app.arenaFrameIdx - 1);
      renderArenaFrame();
    });
    $("btn-arena-next").addEventListener("click", () => {
      stopArenaPlayback();
      const total = ((app.arenaData?.runs || [])[app.arenaRunIdx]?.frames || []).length;
      app.arenaFrameIdx = Math.min(Math.max(0, total - 1), app.arenaFrameIdx + 1);
      renderArenaFrame();
    });
    $("btn-arena-play").addEventListener("click", () => {
      if (app.arenaTimer) {
        stopArenaPlayback();
        return;
      }
      const frames = ((app.arenaData?.runs || [])[app.arenaRunIdx]?.frames || []);
      if (!frames.length) return;
      $("btn-arena-play").textContent = "暂停";
      const interval = Number($("arena-speed").value) || 450;
      app.arenaTimer = window.setInterval(() => {
        app.arenaFrameIdx = (app.arenaFrameIdx + 1) % frames.length;
        renderArenaFrame();
      }, interval);
    });
    $("arena-speed").addEventListener("change", () => {
      if (app.arenaTimer) {
        stopArenaPlayback();
        $("btn-arena-play").click();
      }
    });

    $("btn-refresh-log-files").addEventListener("click", loadLogFiles);
    $("btn-parse-selected-file").addEventListener("click", () => {
      const path = $("log-file-select").value;
      if (!path) { showToast("请先选择一个日志文件", "warn"); return; }
      parseLogRequest({ path });
    });
    $("log-file-select").addEventListener("change", (e) => {
      if (e.target.value) parseLogRequest({ path: e.target.value });
    });
    const logInput = $("log-text-input");
    logInput.addEventListener("input", () => { $("log-char-count").textContent = `${logInput.value.length} 字符`; });
    logInput.addEventListener("dragover", (e) => e.preventDefault());
    logInput.addEventListener("drop", (e) => {
      e.preventDefault();
      const file = e.dataTransfer?.files?.[0];
      if (!file) return;
      file.text().then((txt) => {
        logInput.value = txt;
        $("log-char-count").textContent = `${txt.length} 字符`;
        parseLogRequest({ text: txt });
      });
    });
    $("log-file-upload").addEventListener("change", (e) => {
      const file = e.target.files?.[0];
      if (!file) return;
      file.text().then((txt) => {
        logInput.value = txt;
        $("log-char-count").textContent = `${txt.length} 字符`;
        parseLogRequest({ text: txt });
      });
      e.target.value = "";
    });
    $("btn-clear-log").addEventListener("click", () => {
      logInput.value = "";
      $("log-char-count").textContent = "0 字符";
    });
    $("btn-parse-log-text").addEventListener("click", () => {
      if (!logInput.value.trim()) { showToast("请先粘贴或导入日志文本", "warn"); return; }
      parseLogRequest({ text: logInput.value });
    });

    // 弹窗 & 灯箱快捷键
    document.querySelectorAll("[data-close-modal]").forEach((btn) => {
      btn.addEventListener("click", () => closeModal(btn.dataset.closeModal));
    });
    document.querySelectorAll(".modal-backdrop").forEach((backdrop) => {
      backdrop.addEventListener("click", (e) => { if (e.target === backdrop) backdrop.hidden = true; });
    });
    $("btn-lightbox-prev").addEventListener("click", () => {
      if (!app.lightboxItems.length) return;
      app.lightboxIdx = (app.lightboxIdx - 1 + app.lightboxItems.length) % app.lightboxItems.length;
      renderLightboxItem();
    });
    $("btn-lightbox-next").addEventListener("click", () => {
      if (!app.lightboxItems.length) return;
      app.lightboxIdx = (app.lightboxIdx + 1) % app.lightboxItems.length;
      renderLightboxItem();
    });
    document.addEventListener("keydown", (e) => {
      if (e.key === "Escape") {
        let closed = false;
        ["modal-lightbox", "modal-unlock", "modal-estop", "modal-brain-provider"].forEach((id) => {
          const el = $(id);
          if (el && !el.hidden) { el.hidden = true; closed = true; }
        });
        if (!closed && app.focusedChannel) $("btn-reset-focus").click();
      } else if (!$("modal-lightbox").hidden) {
        if (e.key === "ArrowLeft") $("btn-lightbox-prev").click();
        if (e.key === "ArrowRight") $("btn-lightbox-next").click();
      }
    });
  }

  function startClockAndPeriodicSync() {
    const tick = () => {
      const t = new Date().toTimeString().slice(0, 8);
      $("stat-clock").textContent = t;
      $("present-stat-clock").textContent = t;
    };
    tick();
    window.setInterval(tick, 1000);
    window.setInterval(() => {
      if (app.activeView === "live") {
        fetchLiveState();
        ensureVideoTilesHealthy("periodic_check");
      }
    }, 3500);
  }

  async function init() {
    try {
      const savedTheme = localStorage.getItem(STORAGE_THEME);
      const savedMode = localStorage.getItem(STORAGE_MODE);
      const savedTok = sessionStorage.getItem(STORAGE_TOKEN);
      if (savedTok) app.operatorToken = savedTok;
      applyTheme(savedTheme || "dark");
      applyMode(savedMode || "debug");
    } catch (_) {
      applyTheme("dark");
      applyMode("debug");
    }

    switchRailTab("command");
    updateVoiceUi();
    updateWebcamUi();
    renderControlDelta(false);
    bindEvents();
    if (window.HubI18n) {
      window.HubI18n.onChange(() => {
        applyTheme(app.theme);
        updateLockUi();
        updateWebcamUi();
        const hudBtn = $("btn-toggle-hud");
        if (hudBtn) hudBtn.textContent = app.hudEnabled ? tr("btn_hud_on", "HUD: ON") : tr("btn_hud_off", "HUD: OFF");
      });
    }
    enumerateWebcamDevices();
    startClockAndPeriodicSync();

    await fetchHealth();
    await Promise.all([fetchLiveState(), loadSkills(), fetchBrainStatus()]);
    connectSse();
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();
