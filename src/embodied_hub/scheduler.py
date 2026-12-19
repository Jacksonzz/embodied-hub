"""受控任务调度引擎与 4 把工业级安全锁。

4 把安全锁：
  1. 观摩/操控口令分离（X-Hub-Operator-Token，恒定时间比对，未配则生成一次性随机演示口令）
  2. 全局任务互斥锁（同一时刻仅允许 1 个受控执行任务，冲突严格返回 409）
  3. 前置预检门禁（技能启用态、离线真机拦截、preflight_confirmed 校验与脚本存在性核验）
  4. 最高优先级 E-STOP（强杀整棵子进程树、联动停用 Live 大脑并广播全局急停事件）
"""
from __future__ import annotations

from collections import deque
import datetime as dt
import hmac
import os
import re
import secrets
import signal
import subprocess
import threading
import time
from typing import Any, Callable

try:
    from embodied_hub.skills import PreparedCommand, SkillRegistry
    from embodied_hub.state import HubState, Problem
except ImportError:
    from skills import PreparedCommand, SkillRegistry  # type: ignore[no-redef]
    from state import HubState, Problem  # type: ignore[no-redef]


_ZERO_ERR_RE = re.compile(r"\b(?:ERRORS?\s*[=:]\s*0|0\s+ERRORS?)\b", re.IGNORECASE)
_STATS_ERR_RE = re.compile(r"\bERRORS?\s*[=:]\s*\d+\b", re.IGNORECASE)


def _now_iso() -> str:
    return dt.datetime.now().isoformat(timespec="seconds")


def _kill_process_tree(proc: subprocess.Popen[Any], *, graceful: bool = False, timeout: float = 2.5) -> None:
    """跨平台终止或强杀子进程及其全部派生子进程树（兼容 Windows 与 Linux）。"""
    if proc.poll() is not None:
        return
    pid = proc.pid
    if os.name == "nt":
        if graceful:
            try:
                proc.send_signal(signal.CTRL_BREAK_EVENT)
            except Exception:
                try:
                    proc.terminate()
                except Exception:
                    pass
            try:
                proc.wait(timeout=timeout)
                return
            except subprocess.TimeoutExpired:
                pass
        # 强杀整棵进程树
        try:
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=3.0,
                check=False,
            )
        except Exception:
            pass
        try:
            proc.kill()
        except Exception:
            pass
        try:
            proc.wait(timeout=2.0)
        except Exception:
            pass
    else:
        pgid: int | None = None
        try:
            pgid = os.getpgid(pid)
        except OSError:
            pgid = None
        if graceful:
            try:
                if pgid is not None:
                    os.killpg(pgid, signal.SIGTERM)
                else:
                    proc.terminate()
            except OSError:
                pass
            try:
                proc.wait(timeout=timeout)
                return
            except subprocess.TimeoutExpired:
                pass
        try:
            if pgid is not None:
                os.killpg(pgid, signal.SIGKILL)
            else:
                proc.kill()
        except OSError:
            pass
        try:
            proc.wait(timeout=2.0)
        except Exception:
            pass


class ManagedJob:
    """运行中或已结束的受控任务实例。"""

    def __init__(self, job_id: str, prepared: PreparedCommand, proc: subprocess.Popen[str]) -> None:
        self.job_id = job_id
        self.skill_id = prepared.skill_id
        self.skill_name = prepared.skill_name
        self.params = dict(prepared.clean_params)
        self.proc = proc
        self.pid = proc.pid
        self.started_at = _now_iso()
        self.started_mono = time.monotonic()
        self.ended_at: str | None = None
        self.status = "running"  # running | completed | failed | stopped | estopped
        self.returncode: int | None = None
        self.recent_logs: deque[str] = deque(maxlen=80)
        self.stop_reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        elapsed = round(max(0.0, time.monotonic() - self.started_mono), 2)
        return {
            "job_id": self.job_id,
            "skill_id": self.skill_id,
            "skill_name": self.skill_name,
            "skill_label": self.skill_name,
            "pid": self.pid,
            "status": self.status,
            "params": dict(self.params),
            "started_at": self.started_at,
            "ended_at": self.ended_at,
            "elapsed_s": elapsed,
            "returncode": self.returncode,
            "stop_reason": self.stop_reason,
            "recent_logs": list(self.recent_logs)[-20:],
        }


class TaskScheduler:
    """带 4 把安全锁的受控任务调度引擎。"""

    def __init__(
        self,
        *,
        registry: SkillRegistry,
        state: HubState,
        operator_token: str | None = None,
        ingest_token: str | None = None,
        monitor_url: str = "http://127.0.0.1:8788",
        allow_real_hardware: bool = False,
        on_estop: Callable[[str], Any] | None = None,
    ) -> None:
        self.registry = registry
        self.state = state
        self.monitor_url = monitor_url
        self.ingest_token = (ingest_token or "").strip() or None
        self.allow_real_hardware = bool(allow_real_hardware)
        self._on_estop = on_estop

        # 安全锁 ①：操控口令初始化（绝不硬编码静态口令；未配置时自动生成本次启动随机口令）
        explicit = (operator_token or "").strip()
        env_tok = os.environ.get("HUB_OPERATOR_TOKEN", "").strip()
        if explicit:
            self._operator_token = explicit
            self.operator_auth_mode = "custom"
            self._generated_ephemeral_token: str | None = None
        elif env_tok:
            self._operator_token = env_tok
            self.operator_auth_mode = "env"
            self._generated_ephemeral_token = None
        else:
            # 每次启动动态生成随机一次性演示口令，仅在启动控制台提示一次
            ephemeral = f"demo-{secrets.token_hex(4)}"
            self._operator_token = ephemeral
            self.operator_auth_mode = "ephemeral_local"
            self._generated_ephemeral_token = ephemeral

        # 安全锁 ②：全局互斥锁与活动任务状态
        self._lock = threading.RLock()
        self._active_job: ManagedJob | None = None
        self._last_job: dict[str, Any] | None = None
        self._estop_active: bool = False
        self._estop_at: str | None = None
        self._estop_reason: str | None = None

    @property
    def ephemeral_token_hint(self) -> str | None:
        """仅用于 server.py 启动横幅本地提示一次，绝不通过任何 HTTP API 暴露。"""
        return self._generated_ephemeral_token

    def set_monitor_url(self, monitor_url: str) -> None:
        self.monitor_url = monitor_url

    def set_on_estop(self, callback: Callable[[str], Any] | None) -> None:
        self._on_estop = callback

    # ---- 安全锁 ①：观摩 / 操控口令与推流口令校验 ----

    def verify_operator_token(self, token: str | None) -> bool:
        candidate = (token or "").strip()
        if not candidate or not self._operator_token:
            return False
        return hmac.compare_digest(candidate, self._operator_token)

    def require_operator(self, token: str | None) -> None:
        if not self.verify_operator_token(token):
            raise Problem(
                403,
                "当前为观摩只读模式或操控口令无效，请先通过 X-Hub-Operator-Token 解锁操控权限",
                extra={"unlocked": False, "auth_required": True},
            )

    def verify_ingest_token(self, token: str | None) -> bool:
        if not self.ingest_token:
            return True
        candidate = (token or "").strip()
        if not candidate:
            return False
        return hmac.compare_digest(candidate, self.ingest_token)

    def require_ingest(self, token: str | None) -> None:
        if not self.verify_ingest_token(token):
            raise Problem(403, "推流令牌 X-Hub-Ingest-Token 无效或缺失")

    # ---- 状态查询 ----

    def get_status(self) -> dict[str, Any]:
        with self._lock:
            running = self._active_job.to_dict() if self._active_job is not None else None
            last_job = dict(self._last_job) if self._last_job is not None else None
            estop_active = self._estop_active
            estop_at = self._estop_at
            estop_reason = self._estop_reason
        return {
            "locked": running is not None,
            "running_job": running,
            "last_job": last_job,
            "estop_active": estop_active,
            "estop_at": estop_at,
            "estop_reason": estop_reason,
            "allow_real_hardware": self.allow_real_hardware,
            "preflight_required": False,
        }

    def list_skills_payload(self) -> dict[str, Any]:
        skills = self.registry.list_skills(allow_real_hardware=self.allow_real_hardware)
        sched = self.get_status()
        any_preflight = any(bool(s.get("preflight_required")) for s in skills)
        sched["preflight_required"] = any_preflight
        return {
            "skills": skills,
            "scheduler": sched,
            "running_job": sched["running_job"],
            "locked": sched["locked"],
            "estop_active": sched["estop_active"],
            "preflight_required": any_preflight,
        }

    # ---- 安全锁 ② + ③：受控启动任务 ----

    def run_skill(
        self,
        skill_id: str,
        params: dict[str, Any] | None = None,
        *,
        preflight_confirmed: bool = False,
    ) -> dict[str, Any]:
        # 先做锁 ③（启用态、真机拦截、预检与白名单校验）
        prepared = self.registry.prepare_command(
            skill_id,
            params,
            monitor_url=self.monitor_url,
            preflight_confirmed=preflight_confirmed,
            allow_real_hardware=self.allow_real_hardware,
        )

        # 再抢锁 ②（全局任务互斥锁）
        with self._lock:
            if self._active_job is not None and self._active_job.proc.poll() is None:
                raise Problem(
                    409,
                    f"全局任务互斥锁已占用：当前正在执行 [{self._active_job.skill_name}]，请先停止或等待完成",
                    extra={"running_job": self._active_job.to_dict()},
                )
            # 若此前触发过急停且已确认无残留任务，新任务合法启动时复位急停标志
            if self._estop_active:
                self._estop_active = False
                self._estop_reason = None
                self.state.clear_active_alert()

            env = os.environ.copy()
            env.update(prepared.env_overrides)
            env["PYTHONUNBUFFERED"] = "1"
            env["PYTHONIOENCODING"] = "utf-8"
            env["HUB_MONITOR_URL"] = self.monitor_url
            if self.ingest_token:
                env["HUB_INGEST_TOKEN"] = self.ingest_token

            popen_kwargs: dict[str, Any] = {
                "cwd": str(prepared.cwd),
                "env": env,
                "stdout": subprocess.PIPE,
                "stderr": subprocess.STDOUT,
                "stdin": subprocess.DEVNULL,
                "text": True,
                "encoding": "utf-8",
                "errors": "replace",
                "bufsize": 1,
                "shell": False,
            }
            if os.name == "nt":
                popen_kwargs["creationflags"] = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x200)
            else:
                popen_kwargs["start_new_session"] = True

            try:
                proc = subprocess.Popen(prepared.argv, **popen_kwargs)
            except OSError as exc:
                raise Problem(500, f"启动技能进程失败: {exc}") from None

            job_id = f"job_{dt.datetime.now().strftime('%H%M%S')}_{secrets.token_hex(3)}"
            job = ManagedJob(job_id, prepared, proc)
            self._active_job = job
            job_dict = job.to_dict()

        # 启动后台监控线程实时读取输出并回收退出态
        watcher = threading.Thread(
            target=self._watch_job,
            args=(job,),
            name=f"hub-job-{job.job_id}",
            daemon=True,
        )
        watcher.start()

        self.state.record_system_event(
            level="info",
            title=f"已启动技能：{job.skill_name}",
            reason=f"job_id={job.job_id} | params={job.params}",
            source="scheduler",
            clear_alert=True,
        )
        self.state.publish("scheduler", self.get_status())
        return {"ok": True, "job": job_dict, "scheduler": self.get_status()}

    def _watch_job(self, job: ManagedJob) -> None:
        last_info_push = 0.0
        try:
            stream = job.proc.stdout
            if stream is not None:
                for raw_line in stream:
                    line = raw_line.rstrip("\r\n")
                    if not line:
                        continue
                    job.recent_logs.append(line[:300])
                    scrubbed = _ZERO_ERR_RE.sub("", line)
                    if "sent_frames=" in line:
                        scrubbed = _STATS_ERR_RE.sub("", scrubbed)
                    scrubbed_upper = scrubbed.upper()
                    now = time.monotonic()
                    if any(k in scrubbed_upper for k in ("ERROR", "TRACEBACK", "EXCEPTION", "HOLD-SAFE", "FATAL", "ABORT")):
                        self.state.record_system_event(
                            level="warn" if "WARN" in scrubbed_upper else "error",
                            title=f"[{job.skill_name}] 运行异常输出",
                            reason=line[:300],
                            source="scheduler",
                        )
                        last_info_push = now
                    elif now - last_info_push >= 1.2:
                        self.state.publish("scheduler", {
                            "job_id": job.job_id,
                            "log_line": line[:240],
                            "running_job": job.to_dict(),
                            "locked": True,
                            "estop_active": self._estop_active,
                        })
                        last_info_push = now
        except Exception:
            pass
        finally:
            try:
                if job.proc.stdout is not None and not job.proc.stdout.closed:
                    job.proc.stdout.close()
            except Exception:
                pass
            try:
                rc = job.proc.wait(timeout=3.0)
            except Exception:
                rc = job.proc.poll()
            job.returncode = rc
            job.ended_at = _now_iso()
            with self._lock:
                if job.status == "running":
                    job.status = "completed" if rc == 0 else "failed"
                snapshot = job.to_dict()
                self._last_job = snapshot
                if self._active_job is job:
                    self._active_job = None

            if job.status == "completed":
                self.state.finish_session("completed", reason=f"技能 {job.skill_name} 正常完成")
                self.state.record_system_event(
                    level="info",
                    title=f"技能执行完成：{job.skill_name}",
                    reason=f"退出码 0，总耗时 {snapshot['elapsed_s']}s",
                    source="scheduler",
                )
            elif job.status == "failed":
                tail = job.recent_logs[-1] if job.recent_logs else "无输出"
                self.state.finish_session("failed", reason=tail[:200])
                self.state.record_system_event(
                    level="error",
                    title=f"技能异常退出：{job.skill_name} (code={rc})",
                    reason=tail[:300],
                    hint="请查看事件流或黑匣子复盘排查原因。",
                    source="scheduler",
                )
            elif job.status == "stopped":
                self.state.finish_session("stopped", reason=job.stop_reason or "技能已停止")
            self.state.publish("scheduler", self.get_status())

    # ---- 优雅停止 ----

    @staticmethod
    def _close_proc_pipes(proc: subprocess.Popen[Any]) -> None:
        for pipe in (proc.stdout, proc.stderr, proc.stdin):
            if pipe is not None and not pipe.closed:
                try:
                    pipe.close()
                except Exception:
                    pass

    def stop_running_job(self, reason: str = "操作员请求停止") -> dict[str, Any]:
        with self._lock:
            job = self._active_job
            if job is None or job.proc.poll() is not None:
                self._active_job = None
                return {
                    "ok": True,
                    "stopped": False,
                    "message": "当前没有正在运行的任务",
                    "scheduler": self.get_status(),
                }
            job.status = "stopped"
            job.stop_reason = reason

        _kill_process_tree(job.proc, graceful=True, timeout=2.5)
        self._close_proc_pipes(job.proc)
        with self._lock:
            job.returncode = job.proc.poll()
            job.ended_at = _now_iso()
            self._last_job = job.to_dict()
            if self._active_job is job:
                self._active_job = None

        self.state.finish_session("stopped", reason=reason)
        self.state.record_system_event(
            level="info",
            title=f"已停止技能：{job.skill_name}",
            reason=reason,
            source="scheduler",
        )
        self.state.publish("scheduler", self.get_status())
        return {
            "ok": True,
            "stopped": True,
            "job": job.to_dict(),
            "scheduler": self.get_status(),
        }

    # ---- 安全锁 ④：最高优先级 E-STOP ----

    def trigger_estop(self, reason: str = "操作员触发紧急停止 E-STOP") -> dict[str, Any]:
        clean_reason = str(reason or "操作员触发紧急停止 E-STOP").strip()[:200]
        killed_jobs: list[dict[str, Any]] = []
        with self._lock:
            self._estop_active = True
            self._estop_at = _now_iso()
            self._estop_reason = clean_reason
            job = self._active_job
            if job is not None:
                job.status = "estopped"
                job.stop_reason = clean_reason

        if job is not None:
            _kill_process_tree(job.proc, graceful=False, timeout=0.5)
            self._close_proc_pipes(job.proc)
            with self._lock:
                job.returncode = job.proc.poll()
                job.ended_at = _now_iso()
                snap = job.to_dict()
                killed_jobs.append(snap)
                self._last_job = snap
                if self._active_job is job:
                    self._active_job = None

        # 联动立即停用 Live 视觉大脑
        brain_stopped = False
        if self._on_estop is not None:
            try:
                res = self._on_estop(clean_reason)
                brain_stopped = bool(res)
            except Exception:
                brain_stopped = False

        # 若当前有活跃视频通道，自动抓拍定格快照留证
        channels = self.state.get_active_channel_names()
        capture_ch = "head" if "head" in channels else (channels[0] if channels else None)

        ev = self.state.record_system_event(
            level="estop",
            title="紧急停止 E-STOP 已生效",
            reason=clean_reason,
            hint="已强杀全部受控任务子进程树并停用 Live 大脑；确认现场安全后可重新启动任务以复位。",
            source="estop",
            capture_channel=capture_ch,
        )
        sched_status = self.get_status()
        self.state.publish("scheduler", sched_status)
        return {
            "ok": True,
            "estop_active": True,
            "reason": clean_reason,
            "killed_jobs": killed_jobs,
            "brain_stopped": brain_stopped,
            "event": ev,
            "scheduler": sched_status,
        }

    def shutdown(self) -> None:
        """服务关闭时强清理残留子进程，避免遗留孤儿进程。"""
        with self._lock:
            job = self._active_job
            self._active_job = None
        if job is not None and job.proc.poll() is None:
            job.status = "stopped"
            _kill_process_tree(job.proc, graceful=False, timeout=1.0)
            self._close_proc_pipes(job.proc)
