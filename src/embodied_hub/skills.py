"""泛化技能注册表加载器与白名单参数校验器。

严格遵循声明式配置原则：
- 仅从 skills.json 读取任务模板与参数约束，绝不在代码中硬编码具体业务命令；
- 所有外部传入参数经过严格白名单（类型、范围、枚举、正则）校验，拒绝任何未知参数；
- 仅产出列表形式 argv（绝不使用 shell=True），杜绝命令注入风险。
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import math
import os
from pathlib import Path
import re
import sys
import threading
from typing import Any
from urllib.parse import urlsplit

try:
    from embodied_hub.state import Problem, is_path_within, safe_read_file
except ImportError:
    from state import Problem, is_path_within, safe_read_file  # type: ignore[no-redef]


_SAFE_STRING_PARAM_RE = re.compile(r"^[A-Za-z0-9_.,:/@#+= -]{0,120}$")
_SAFE_SKILL_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
_SAFE_ENV_KEY_RE = re.compile(r"^[A-Z][A-Z0-9_]{0,63}$")
_MAX_SKILLS_JSON_BYTES = 512 * 1024


@dataclass(frozen=True)
class PreparedCommand:
    """经过白名单校验、可直接交付 subprocess.Popen(shell=False) 的安全执行规格。"""

    skill_id: str
    skill_name: str
    argv: list[str]
    cwd: Path
    env_overrides: dict[str, str]
    clean_params: dict[str, Any]
    requires_real_hardware: bool
    preflight_required: bool


def _resolve_sim_python() -> str:
    """优先选用环境变量 HUB_SIM_PYTHON 指定的仿真解释器，未配置或不可执行则回退当前解释器。"""
    override = os.environ.get("HUB_SIM_PYTHON", "").strip()
    if override:
        cand = Path(override).expanduser()
        if cand.is_file() and (os.name == "nt" or os.access(cand, os.X_OK)):
            return str(cand)
    return sys.executable


def _validate_monitor_url(url: str) -> str:
    parsed = urlsplit(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise Problem(400, f"非法的 monitor_url: {url!r}")
    return url


def _extract_option_values(options: Any) -> list[str]:
    values: list[str] = []
    if not isinstance(options, list):
        return values
    for item in options:
        if isinstance(item, dict) and "value" in item:
            values.append(str(item["value"]))
        elif isinstance(item, (str, int, float)) and not isinstance(item, bool):
            values.append(str(item))
    return values


class SkillRegistry:
    """声明式技能注册表（支持热重载 + 严格白名单校验）。"""

    def __init__(self, config_path: Path | str, repo_root: Path | str) -> None:
        self.config_path = Path(config_path).resolve()
        self.repo_root = Path(repo_root).resolve()
        self._lock = threading.RLock()
        self._mtime_ns: int = -1
        self._version: str = "1.0"
        self._skills: list[dict[str, Any]] = []
        self._by_id: dict[str, dict[str, Any]] = {}
        self.reload(force=True)

    def reload(self, *, force: bool = False) -> None:
        with self._lock:
            try:
                st = self.config_path.stat()
                mtime_ns = st.st_mtime_ns
            except OSError as exc:
                raise Problem(500, f"无法读取技能配置文件 {self.config_path.name}: {exc}") from None
            if not force and mtime_ns == self._mtime_ns:
                return
            raw_bytes = safe_read_file(self.config_path.parent, self.config_path, _MAX_SKILLS_JSON_BYTES)
            try:
                doc = json.loads(raw_bytes.decode("utf-8-sig"))
            except ValueError as exc:
                raise Problem(500, f"技能配置文件 JSON 格式无效: {exc}") from None
            if not isinstance(doc, dict) or not isinstance(doc.get("skills"), list):
                raise Problem(500, "skills.json 必须包含 skills 列表")

            skills: list[dict[str, Any]] = []
            by_id: dict[str, dict[str, Any]] = {}
            for item in doc["skills"]:
                if not isinstance(item, dict):
                    continue
                sid = str(item.get("id") or "").strip()
                if not _SAFE_SKILL_ID_RE.fullmatch(sid):
                    raise Problem(500, f"skills.json 包含非法技能 ID: {sid!r}")
                if sid in by_id:
                    raise Problem(500, f"skills.json 存在重复技能 ID: {sid!r}")
                tmpl = item.get("command_template")
                if not isinstance(tmpl, list) or not tmpl or not all(isinstance(x, str) and x for x in tmpl):
                    raise Problem(500, f"技能 {sid} 缺少有效的 command_template 字符串列表")
                norm = dict(item)
                norm["id"] = sid
                norm["name"] = str(item.get("name") or sid)
                norm["category"] = str(item.get("category") or "general")
                norm["badge"] = str(item.get("badge") or "")
                norm["risk_level"] = str(item.get("risk_level") or "safe")
                norm["description"] = str(item.get("description") or "")
                norm["enabled"] = bool(item.get("enabled", False))
                norm["requires_real_hardware"] = bool(item.get("requires_real_hardware", False))
                norm["preflight_required"] = bool(item.get("preflight_required", False))
                norm["disabled_reason"] = str(item.get("disabled_reason") or "")
                norm["cwd"] = str(item.get("cwd") or ".")
                norm["required_files"] = [str(x) for x in (item.get("required_files") or []) if isinstance(x, str)]
                norm["params"] = [dict(p) for p in (item.get("params") or []) if isinstance(p, dict) and p.get("name")]
                norm["env"] = {
                    str(k): str(v)
                    for k, v in (item.get("env") or {}).items()
                    if isinstance(k, str) and _SAFE_ENV_KEY_RE.fullmatch(k)
                }
                skills.append(norm)
                by_id[sid] = norm

            self._version = str(doc.get("version") or "1.0")
            self._skills = skills
            self._by_id = by_id
            self._mtime_ns = mtime_ns

    def _check_required_files(self, skill: dict[str, Any]) -> tuple[bool, list[str]]:
        missing: list[str] = []
        for rel in skill.get("required_files") or []:
            if ".." in rel or rel.startswith(("/", "\\")):
                missing.append(rel)
                continue
            target = self.repo_root / rel
            if not is_path_within(self.repo_root, target, directory=False):
                missing.append(rel)
        return len(missing) == 0, missing

    def list_skills(self, *, allow_real_hardware: bool = False) -> list[dict[str, Any]]:
        """返回面向前端的技能元数据清单（绝不暴露内部路径模板细节）。"""
        self.reload(force=False)
        with self._lock:
            skills_copy = list(self._skills)
        out: list[dict[str, Any]] = []
        for sk in skills_copy:
            files_ok, missing = self._check_required_files(sk)
            effective_enabled = bool(sk["enabled"]) and (
                allow_real_hardware or not sk["requires_real_hardware"]
            )
            disabled_reason = sk["disabled_reason"]
            if not sk["enabled"] and not disabled_reason:
                disabled_reason = "该技能当前处于禁用状态"
            elif sk["requires_real_hardware"] and not allow_real_hardware:
                disabled_reason = disabled_reason or "当前服务未开放真机硬件执行权限"
            elif not files_ok:
                disabled_reason = f"缺少运行脚本: {', '.join(missing)}"

            # 面向前端清洗参数定义（隐藏 cli_flag 等后端实现细节）
            ui_params: list[dict[str, Any]] = []
            for p in sk["params"]:
                item: dict[str, Any] = {
                    "name": str(p["name"]),
                    "label": str(p.get("label") or p["name"]),
                    "type": str(p.get("type") or "string"),
                    "default": p.get("default"),
                }
                for opt_k in ("options", "min", "max", "step", "description", "placeholder"):
                    if opt_k in p:
                        item[opt_k] = p[opt_k]
                ui_params.append(item)

            out.append({
                "id": sk["id"],
                "name": sk["name"],
                "label": sk["name"],
                "category": sk["category"],
                "badge": sk["badge"],
                "risk_level": sk["risk_level"],
                "description": sk["description"],
                "enabled": effective_enabled,
                "configured_enabled": bool(sk["enabled"]),
                "requires_real_hardware": bool(sk["requires_real_hardware"]),
                "preflight_required": bool(sk["preflight_required"]),
                "disabled_reason": disabled_reason,
                "files_ready": files_ok,
                "missing_files": missing,
                "params": ui_params,
            })
        return out

    def get_skill(self, skill_id: str) -> dict[str, Any]:
        self.reload(force=False)
        if not isinstance(skill_id, str) or not _SAFE_SKILL_ID_RE.fullmatch(skill_id.strip()):
            raise Problem(400, f"非法技能 ID: {skill_id!r}")
        with self._lock:
            sk = self._by_id.get(skill_id.strip())
        if sk is None:
            raise Problem(404, f"未注册的技能: {skill_id}")
        return dict(sk)

    def _validate_param_value(self, spec: dict[str, Any], raw_val: Any) -> Any:
        name = str(spec["name"])
        ptype = str(spec.get("type") or "string").strip().lower()

        if ptype in ("select", "enum"):
            choices = _extract_option_values(spec.get("options"))
            if not isinstance(raw_val, (str, int, float)) or isinstance(raw_val, bool):
                raise Problem(400, f"参数 {name} 类型非法")
            if isinstance(raw_val, float):
                if not math.isfinite(raw_val):
                    raise Problem(400, f"参数 {name} 非有限数值")
                val_s = str(int(raw_val)) if raw_val.is_integer() else str(raw_val)
            else:
                val_s = str(raw_val).strip()
            if val_s not in choices:
                try:
                    f_cand = float(val_s)
                    if math.isfinite(f_cand) and f_cand.is_integer() and str(int(f_cand)) in choices:
                        val_s = str(int(f_cand))
                except ValueError:
                    pass
            if val_s not in choices:
                raise Problem(400, f"参数 {name}={val_s!r} 不在允许白名单 {choices} 内")
            return val_s

        if ptype in ("bool", "boolean"):
            if isinstance(raw_val, bool):
                return raw_val
            if isinstance(raw_val, str) and raw_val.strip().lower() in ("true", "false"):
                return raw_val.strip().lower() == "true"
            raise Problem(400, f"参数 {name} 必须为布尔值 true/false")

        if ptype in ("int", "integer"):
            if isinstance(raw_val, bool):
                raise Problem(400, f"参数 {name} 必须为整数")
            try:
                num = float(raw_val)
            except (TypeError, ValueError):
                raise Problem(400, f"参数 {name} 必须为整数") from None
            if not math.isfinite(num) or int(num) != num:
                raise Problem(400, f"参数 {name} 必须为整数")
            ival = int(num)
            lo = spec.get("min")
            hi = spec.get("max")
            if lo is not None and ival < int(lo):
                raise Problem(400, f"参数 {name}={ival} 小于允许下限 {lo}")
            if hi is not None and ival > int(hi):
                raise Problem(400, f"参数 {name}={ival} 大于允许上限 {hi}")
            return ival

        if ptype in ("float", "number"):
            if isinstance(raw_val, bool):
                raise Problem(400, f"参数 {name} 必须为数值")
            try:
                fval = float(raw_val)
            except (TypeError, ValueError):
                raise Problem(400, f"参数 {name} 必须为数值") from None
            if not math.isfinite(fval):
                raise Problem(400, f"参数 {name} 非有限数值")
            lo = spec.get("min")
            hi = spec.get("max")
            if lo is not None and fval < float(lo):
                raise Problem(400, f"参数 {name}={fval} 小于允许下限 {lo}")
            if hi is not None and fval > float(hi):
                raise Problem(400, f"参数 {name}={fval} 大于允许上限 {hi}")
            return int(fval) if fval.is_integer() else round(fval, 4)

        if ptype in ("str", "string"):
            if not isinstance(raw_val, str):
                raise Problem(400, f"参数 {name} 必须为字符串")
            max_len = int(spec.get("max_length", 120))
            if len(raw_val) > max_len:
                raise Problem(400, f"参数 {name} 长度超过 {max_len}")
            regex = spec.get("regex")
            pat = re.compile(regex) if isinstance(regex, str) else _SAFE_STRING_PARAM_RE
            if not pat.fullmatch(raw_val):
                raise Problem(400, f"参数 {name} 包含不允许的字符")
            return raw_val

        raise Problem(500, f"技能参数 {name} 配置了未知类型 {ptype!r}")

    def prepare_command(
        self,
        skill_id: str,
        raw_params: dict[str, Any] | None = None,
        *,
        monitor_url: str,
        preflight_confirmed: bool = False,
        allow_real_hardware: bool = False,
    ) -> PreparedCommand:
        """执行启用态、预检门禁、文件存在性与参数白名单校验，产出安全 argv。"""
        sk = self.get_skill(skill_id)

        # 1. 启用状态与真机保护门禁
        if not sk["enabled"]:
            raise Problem(
                403,
                sk["disabled_reason"] or f"技能 {skill_id} 当前已禁用，禁止启动",
                extra={"skill_id": skill_id, "requires_real_hardware": sk["requires_real_hardware"]},
            )
        if sk["requires_real_hardware"] and not allow_real_hardware:
            raise Problem(
                403,
                sk["disabled_reason"] or "当前运行于离线保护模式，禁止执行真机硬件技能",
                extra={"skill_id": skill_id, "requires_real_hardware": True},
            )

        # 2. 前置预检门禁（安全锁 ③）
        if sk["preflight_required"] and not preflight_confirmed:
            raise Problem(
                412,
                f"技能 {sk['name']} 需要先通过前置安全预检并明确确认 (preflight_confirmed=true)",
                extra={"skill_id": skill_id, "preflight_required": True},
            )

        files_ok, missing = self._check_required_files(sk)
        if not files_ok:
            raise Problem(
                412,
                f"前置预检失败：缺少必要脚本文件 {', '.join(missing)}",
                extra={"skill_id": skill_id, "missing_files": missing},
            )

        # 3. 严格参数白名单校验
        if raw_params is None:
            input_params: dict[str, Any] = {}
        elif isinstance(raw_params, dict):
            input_params = raw_params
        else:
            raise Problem(400, "params 必须为 JSON 对象")

        param_specs = {str(p["name"]): p for p in sk["params"]}
        unknown = [k for k in input_params if k not in param_specs]
        if unknown:
            raise Problem(400, f"拒绝未声明的参数: {', '.join(sorted(unknown))}")

        clean_params: dict[str, Any] = {}
        for p in sk["params"]:
            pname = str(p["name"])
            if pname in input_params and input_params[pname] is not None:
                clean_params[pname] = self._validate_param_value(p, input_params[pname])
            elif "default" in p:
                clean_params[pname] = self._validate_param_value(p, p["default"])

        # 4. 构造安全工作目录
        rel_cwd = str(sk.get("cwd") or ".").strip()
        if rel_cwd in (".", ""):
            cwd = self.repo_root
        else:
            if ".." in rel_cwd or rel_cwd.startswith(("/", "\\")):
                raise Problem(500, f"技能 {skill_id} 配置了非法 cwd")
            cwd = self.repo_root / rel_cwd
            if not is_path_within(self.repo_root, cwd, directory=True):
                raise Problem(500, f"技能 {skill_id} 的工作目录无效")

        # 5. 安全渲染命令模板（纯列表，绝不走 shell）
        safe_monitor_url = _validate_monitor_url(monitor_url)
        placeholders = {
            "{python}": sys.executable,
            "{sim_python}": _resolve_sim_python(),
            "{monitor_url}": safe_monitor_url,
        }
        argv: list[str] = []
        for token in sk["command_template"]:
            if token in placeholders:
                argv.append(placeholders[token])
            else:
                rendered = token
                for k, v in placeholders.items():
                    if k in rendered:
                        rendered = rendered.replace(k, v)
                argv.append(rendered)

        # 追加白名单校验后的 CLI 参数
        for p in sk["params"]:
            pname = str(p["name"])
            if pname not in clean_params:
                continue
            val = clean_params[pname]
            mode_map = p.get("mode_flag_map")
            if isinstance(mode_map, dict):
                flag = mode_map.get(str(val))
                if isinstance(flag, str) and flag:
                    argv.append(flag)
                continue
            cli_flag = p.get("cli_flag")
            if not isinstance(cli_flag, str) or not cli_flag:
                continue
            ptype = str(p.get("type") or "string").strip().lower()
            if ptype in ("bool", "boolean"):
                if val is True:
                    argv.append(cli_flag)
                elif val is False and isinstance(p.get("cli_false_flag"), str) and p["cli_false_flag"]:
                    argv.append(p["cli_false_flag"])
            else:
                argv.extend([cli_flag, str(val)])

        env_overrides = dict(sk.get("env") or {})
        if not sys.platform.startswith("linux") and env_overrides.get("MUJOCO_GL") == "egl":
            # Windows 与 macOS 均不支持 Linux EGL，避免覆盖本地 OpenGL 后端
            env_overrides.pop("MUJOCO_GL", None)

        return PreparedCommand(
            skill_id=sk["id"],
            skill_name=sk["name"],
            argv=argv,
            cwd=cwd,
            env_overrides=env_overrides,
            clean_params=clean_params,
            requires_real_hardware=bool(sk["requires_real_hardware"]),
            preflight_required=bool(sk["preflight_required"]),
        )
