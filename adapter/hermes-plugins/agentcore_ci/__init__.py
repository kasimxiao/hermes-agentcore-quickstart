"""agentcore_ci：Hermes 终端后端插件 —— terminal / execute_code / 文件工具 / skill 脚本全部在
Amazon Bedrock AgentCore Code Interpreter(CI)会话里执行，Runtime VM 本身不跑模型写的任何命令。

官方扩展点(website/docs/developer-guide/terminal-environment-plugin.md)，不改 Hermes 源码：
  HERMES_HOME/plugins/agentcore_ci/ + plugins.enabled: [agentcore_ci] + terminal.backend: agentcore_ci

要点(细节见 docs/07-代码沙箱插件.md)
  * 继承 BaseEnvironment：沿用 Hermes 的会话快照(export/函数跨命令保留)、cwd 标记、超时/中断、后台进程登记与轮询、
    execute_code 的远程文件 RPC(内核/逐次脚本)；本类只实现 _run_bash()/cleanup() 与传输层。
  * 一个 Hermes 环境(task_id)一个 CI 会话，首次执行时惰性创建；cleanup 时 StopCodeInterpreterSession；
    会话失效(超时/被停/404)自动重建并标记 environment_recreated。
  * 路径映射：CI 沙箱用户写不了 /mnt、writeFiles 只收家目录相对路径 → 宿主路径 P 在 CI 里落在 <home>/hroot/P，
    命令文本正向映射、输出反向映射，模型全程只看到宿主路径(skill_dir、附件、outbox 路径都不用改)。
  * 后台 `&`：CI 每次调用返回时会杀掉派生的全部进程 → 含后台 `&` 的命令经常驻守护任务(startCommandExecution)执行。
  * 文件同步(FileSyncManager)：个人 skills、企业 external_dirs(/mnt/org-*/skills)、Hermes 缓存目录、workspace/inbox
    增量推入 CI(按 mtime/哈希，5 s 节流，热发布自动跟上)；不回写宿主(不调 sync_back)。
  * 凭证：调 CI 的客户端每次新建，凭证来自 ci_files.SharedCredentials(进程内共享、跨进程串行取、有限重试；
    按 HERMES_CI_CRED_EPOCH_FILE 的内容区分 V2 快照前后的凭证)。并发取元数据凭证会大量超时(10 路并发约 10% 失败)。
  * 按对话的目录(HERMES_CI_TASK_DIRS，如 <HERMES_HOME>/workspace/outbox/{conversation})：建会话时在沙箱里预建。
  * 家目录覆盖层(HERMES_CI_HOME_OVERLAY)：把宿主上一个目录原样镜像到 CI 家目录(如 .config/matplotlib/matplotlibrc
    让 matplotlib 默认用沙箱自带的中文字体)，走同一个 FileSyncManager，SANDBOX 网络模式下也可用。
"""
from __future__ import annotations

import importlib.util
import logging
import os
import shlex
import threading
import time
from pathlib import Path

from agent.terminal_env_provider import TerminalEnvironmentProvider
from terminal_backends.environment import BaseEnvironment, EnvironmentConnectionError
from terminal_backends.environment_output import _ThreadedProcessHandle
from terminal_backends.file_sync import FileSyncManager

from . import ci_files as cf

logger = logging.getLogger(__name__)

NAME = "agentcore_ci"
_EXCLUDED_DIRS = {".git", "node_modules", ".hub", ".archive", ".curator_backups", "__pycache__", ".venv", "venv"}
MAX_SYNC_FILE = 50 * 1024 * 1024


def _env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def _hermes_home() -> str:
    try:
        from hermes_constants import get_hermes_home
        return str(get_hermes_home())
    except Exception:
        return os.environ.get("HERMES_HOME", os.path.expanduser("~/.hermes"))


class AgentCoreCIEnvironment(BaseEnvironment):
    """BaseEnvironment 子类：每条命令 = 一次 InvokeCodeInterpreter(executeCommand)。"""

    _stdin_mode = "payload"                 # stdin 不经过路径映射：在 _run_bash 里以 heredoc 拼到映射后的脚本后面
    _sudo_askpass_runtime_checked = True    # CI 用户无 sudo，不做探测
    _snapshot_timeout = 60
    cleanup_stops_processes = True          # cleanup 会 Stop 会话，后台进程随之结束
    uses_host_filesystem = False

    def __init__(self, *, cwd: str, timeout: int, task_id: str = "default", identifier: str, region: str,
                 session_timeout: int = 3600, map_prefixes=(), sync_dirs=(), home_overlay: str = "",
                 persist_env: bool = True, task_dirs: str = ""):
        super().__init__(cwd=cwd, timeout=timeout, persist_env=persist_env)
        self._task_id = task_id
        self._identifier, self._region, self._session_timeout = identifier, region, int(session_timeout)
        self._home = _hermes_home()
        self._map_prefixes = list(map_prefixes)
        self._sync_dirs = list(sync_dirs)
        self._home_overlay = home_overlay
        self._task_dirs = task_dirs              # 每个会话预建的宿主路径模板(如 outbox/{conversation})，见 ci_files.task_dirs
        self._ci: cf.CISession | None = None
        self._map: cf.PathMap | None = None
        self._lock = threading.RLock()
        self._daemon_lock = threading.Lock()
        self._daemon_task = None
        self._state_file = None
        self._sync_manager = None
        self.metrics = {"sessions_created": 0, "last_session_create_s": None, "commands": 0, "daemon_commands": 0}
        self._state: dict | None = None
        self._state_lock = threading.Lock()
        self._exec_seq = 0                  # 脏标记：每条命令开始/结束各 +1，写进会话状态文件，shim 据此判断本对话要不要取回 outbox

    # ------------------------------------------------------------ 会话
    def _ensure_ready(self):
        if self._ci is not None:
            return
        with self._lock:
            if self._ci is not None:
                return
            t0 = time.time()
            ci = cf.CISession(self._identifier, self._region, timeout_s=self._session_timeout,
                              name=f"hermes-{self._task_id}"[:100].replace(":", "-"))
            try:
                ci.start()
                t_api = time.time()
                home = ci.resolve_home()
                self.metrics["last_resolve_home_s"] = round(time.time() - t_api, 3)
                self.metrics["last_start_timing"] = getattr(ci, "start_timing", None)
            except Exception as e:  # noqa: BLE001
                raise EnvironmentConnectionError(f"AgentCore Code Interpreter session start failed: {e}") from e
            root = home.rstrip("/") + "/" + cf.ROOT_NAME
            prefixes = set(self._map_prefixes) | {self._home}
            for d in self._sync_dirs:
                if not any(d == p or d.startswith(p.rstrip("/") + "/") for p in prefixes):
                    prefixes.add(d)
            pm = cf.PathMap(root, prefixes)
            ws = pm.ci_path(os.path.join(self._home, "workspace"))
            mk = [pm.ci_path(p) for p in pm.prefixes] + [ws, ws + "/inbox", ws + "/outbox", f"{root}/{cf.CTL_DIR}"]
            mk += [pm.ci_path(d) for d in cf.task_dirs(self._task_dirs, self._task_id) if pm.covers(d)]
            ci.run("mkdir -p " + " ".join(shlex.quote(m) for m in mk) + f" && chmod 700 {shlex.quote(root)}", 30)
            self._map = pm
            self._ci = ci
            self._daemon_task = None
            self._sync_manager = FileSyncManager(
                get_files_fn=self._sync_files, upload_fn=self._upload_one, delete_fn=self._delete_remote,
                bulk_upload_fn=self._bulk_upload)
            t1 = time.time()
            self._sync_manager.sync(force=True)
            t2 = time.time()
            self._snapshot_ready = False
            self.init_session()
            self.metrics.update(sessions_created=self.metrics["sessions_created"] + 1,
                                last_session_create_s=round(time.time() - t0, 3),
                                last_start_s=round(t1 - t0, 3), last_initial_sync_s=round(t2 - t1, 3),
                                last_snapshot_s=round(time.time() - t2, 3), session_id=ci.session_id)
            with self._state_lock:
                self._state = {
                    "task_id": self._task_id, "identifier": self._identifier, "region": self._region,
                    "session_id": ci.session_id, "home": home, "root": root, "prefixes": pm.prefixes,
                    "started": ci.started_at, "metrics": self.metrics,
                    "exec_seq": self._exec_seq, "last_exec": time.time()}
                self._state_file = cf.write_state(self._home, self._task_id, self._state)
            logger.info("agentcore_ci: session %s ready for task %s in %.2fs", ci.session_id, self._task_id,
                        time.time() - t0)

    def _mark_exec(self):
        """脏标记：本会话又执行了一条命令(terminal / execute_code / 文件工具 / process 最终都走 _run_bash)。
        只改本地状态文件(毫秒级)；shim 每轮结束只取回 exec_seq 比上次取回时大的、属于本对话的会话"""
        with self._state_lock:
            self._exec_seq += 1
            if self._state is not None and self._state_file:
                self._state.update(exec_seq=self._exec_seq, last_exec=time.time())
                try:
                    cf.write_state(self._home, self._task_id, self._state)
                except Exception:  # noqa: BLE001  标记写失败不影响命令(最坏少取回一次，下轮补)
                    logger.debug("agentcore_ci: mark exec failed", exc_info=True)

    def _invalidate(self):
        with self._lock:
            old, self._ci = self._ci, None
            self._daemon_task = None
            with self._state_lock:
                cf.remove_state(self._state_file)
                self._state_file, self._state = None, None
        if old is not None:
            logger.warning("agentcore_ci: session %s gone; will recreate", old.session_id)

    def _before_execute(self) -> None:
        self._ensure_ready()
        try:
            self._sync_manager.sync()
        except Exception:  # noqa: BLE001  同步失败不阻塞命令(下次重试)
            logger.warning("agentcore_ci: file sync failed", exc_info=True)

    # ------------------------------------------------------------ 文件同步(宿主 → CI，只推不拉)
    def _sync_files(self) -> list[tuple[str, str]]:
        pm, files, seen = self._map, [], set()
        roots = list(self._sync_dirs)
        try:
            from agent.skill_utils import get_external_skills_dirs
            roots += [str(d) for d in get_external_skills_dirs()]
        except Exception:  # noqa: BLE001
            pass
        roots.append(os.path.join(self._home, "skills"))
        for root in roots:
            if not os.path.isdir(root) or root in seen:
                continue
            seen.add(root)
            for dirpath, dirnames, filenames in os.walk(root):
                dirnames[:] = sorted(d for d in dirnames if d not in _EXCLUDED_DIRS)
                for fn in filenames:
                    p = os.path.join(dirpath, fn)
                    try:
                        if os.path.islink(p) or not os.path.isfile(p) or os.path.getsize(p) > MAX_SYNC_FILE:
                            continue
                    except OSError:
                        continue
                    files.append((p, pm.ci_path(os.path.abspath(p))))
        files += cf.overlay_files(self._home_overlay, self._ci.home)    # 家目录覆盖层：落在 CI 家目录(不经路径映射)
        try:  # Hermes 自己的缓存目录(图片/文档/附件/spillover…)：宿主路径即 CI 映射路径
            from terminal_backends.credential_files import iter_cache_files
            for e in iter_cache_files(container_base=self._home):
                files.append((e["host_path"], pm.ci_path(e["container_path"])))
        except Exception:  # noqa: BLE001
            logger.debug("agentcore_ci: cache file listing failed", exc_info=True)
        return files

    def _rel(self, ci_abs: str) -> str:
        return cf._rel(self._ci, ci_abs)

    def _bulk_upload(self, files: list[tuple[str, str]]) -> None:
        items = []
        for host, remote in files:
            with open(host, "rb") as f:
                items.append((self._rel(remote), f.read()))
        self._ci.write_files(items)

    def _upload_one(self, host: str, remote: str) -> None:
        self._bulk_upload([(host, remote)])

    def _delete_remote(self, remote_paths: list[str]) -> None:
        self._ci.run("rm -f " + " ".join(shlex.quote(p) for p in remote_paths), 60)

    # ------------------------------------------------------------ 执行
    def _run_bash(self, cmd_string: str, *, login: bool = False, timeout: int = 120, stdin_data: str | None = None):
        self._ensure_ready()
        marker = cf.new_marker()

        def exec_fn() -> tuple[str, int]:
            self._mark_exec()
            try:
                return _exec()
            finally:
                self._mark_exec()               # 结束再标一次：shim 读到的 seq 一定覆盖到命令写完的文件

        def _exec() -> tuple[str, int]:
            for attempt in (0, 1):
                ci, pm = self._ci, self._map
                if ci is None:
                    self._ensure_ready(); ci, pm = self._ci, self._map
                script = pm.to_ci(cmd_string)
                if stdin_data:   # stdin 内容不做路径映射，execute_code 的代码写入除外(见 ci_files.map_code_ship)
                    script = self._embed_stdin_heredoc(script, cf.map_code_ship(cmd_string, stdin_data, pm))
                try:
                    out, rc = self._dispatch(ci, script, login=login, timeout=timeout, marker=marker)
                    return pm.to_host(out), rc
                except cf.CISessionGone:
                    self._invalidate()
                    if attempt:
                        return "[agentcore_ci] Code Interpreter session expired and could not be recreated", 1
                    self._mark_recreated()                       # 结果带 environment_recreated：后台进程/未同步文件已丢
                except Exception as e:  # noqa: BLE001
                    logger.warning("agentcore_ci: command failed", exc_info=True)
                    return f"[agentcore_ci] {e}", 1
            return "[agentcore_ci] unreachable", 1

        return _ThreadedProcessHandle(exec_fn, cancel_fn=lambda: self._cancel(marker))

    def _stage(self, ci, script: str, marker: str) -> str:
        path = f"{ci.home.rstrip('/')}/{cf.ROOT_NAME}/{cf.CTL_DIR}/run-{marker}.sh"
        ci.write_files([(self._rel(path), script.encode("utf-8", "surrogateescape"))])
        return path

    def _dispatch(self, ci, script: str, *, login: bool, timeout: int, marker: str) -> tuple[str, int]:
        t = max(1, int(timeout or self.timeout or 120))
        bash = ["bash", "-l"] if login else ["bash"]
        staged = self._stage(ci, script, marker) if len(script) > cf.INLINE_MAX else None
        self.metrics["commands"] += 1
        if cf.has_background(script):
            return self._via_daemon(ci, script, staged, bash, t, marker)
        # 标记放在第一个位置参数(给 pkill -f 用)，$0 仍是 bash：报错信息与 local 后端一致
        body = (" ".join(bash) + f" {shlex.quote(staged)} {marker}") if staged else \
            (" ".join(bash) + f" -c {shlex.quote(script)} bash {marker}")
        cmd = f"timeout -k 5 {t} {body}"
        if staged:
            cmd += f"; __rc=$?; rm -f {shlex.quote(staged)}; exit $__rc"
        else:
            cmd = "exec " + cmd
        return ci.run(cmd, timeout=t + 10)

    # ---- 守护进程：让 `cmd &` 的后台进程跨调用存活
    def _ctl(self, ci) -> str:
        return f"{ci.home.rstrip('/')}/{cf.ROOT_NAME}/{cf.CTL_DIR}"

    def _ensure_daemon(self, ci):
        with self._daemon_lock:
            ctl = self._ctl(ci)
            out, rc = ci.run(f"python3 {ctl}/c.py {ctl}/d.sock --ping 2>/dev/null", 30)
            if "pong" in out:
                self._daemon_task = self._daemon_task or "running"
                return
            ci.write_files([(self._rel(f"{ctl}/d.py"), cf.DAEMON_SRC.encode()),
                            (self._rel(f"{ctl}/c.py"), cf.CLIENT_SRC.encode())])
            self._daemon_task = ci.start_task(f"exec python3 {ctl}/d.py {ctl}/d.sock")
            for _ in range(30):
                out, rc = ci.run(f"python3 {ctl}/c.py {ctl}/d.sock --ping 2>/dev/null", 30)
                if "pong" in out:
                    return
                time.sleep(0.3)
            raise cf.CIError(f"daemon did not come up: {ci.get_task(self._daemon_task)}")

    def _via_daemon(self, ci, script, staged, bash, t, marker):
        ctl = self._ctl(ci)
        if self._daemon_task is None:
            self._ensure_daemon(ci)
        if staged is None:
            staged = self._stage(ci, script, marker)
        self.metrics["daemon_commands"] += 1
        argv = " ".join(shlex.quote(a) for a in ["timeout", "-k", "5", str(t), *bash, staged, marker])
        cmd = f"python3 {ctl}/c.py {ctl}/d.sock {argv}; __rc=$?; rm -f {shlex.quote(staged)}; exit $__rc"
        out, rc = ci.run(cmd, timeout=t + 10)
        if rc == 199 and cf.NODAEMON in out:              # 守护任务没了(被 stopTask/异常退出)：重启一次
            self._daemon_task = None
            self._ensure_daemon(ci)
            staged = self._stage(ci, script, marker)
            out, rc = ci.run(f"python3 {ctl}/c.py {ctl}/d.sock {argv}; __rc=$?; rm -f {shlex.quote(staged)}; exit $__rc",
                             timeout=t + 10)
        return out, rc

    def _cancel(self, marker: str) -> None:
        ci = self._ci
        if ci is None:
            return
        pat = shlex.quote(cf.marker_pattern(marker))
        try:
            ci.run(f"pkill -TERM -f {pat}; sleep 1; pkill -KILL -f {pat}; true", 20)
        except Exception:  # noqa: BLE001
            logger.debug("agentcore_ci: cancel failed", exc_info=True)

    # ------------------------------------------------------------ 清理
    def cleanup(self):
        with self._lock:
            ci, self._ci = self._ci, None
            with self._state_lock:
                cf.remove_state(self._state_file)
                self._state_file, self._state = None, None
            if ci is None:
                return
            ci.stop()           # 非"不存在"类错误会抛出：沙箱可能还活着，Hermes 不会把后台进程判为 lost
            logger.info("agentcore_ci: stopped session %s (task %s)", ci.session_id, self._task_id)

    # ------------------------------------------------------------ 给 shim/测试用
    def push_files(self, files: list[tuple[str, str]]) -> int:
        """[(本地文件, 宿主视角目标路径)] → CI 映射路径"""
        self._ensure_ready()
        items = []
        for local, target in files:
            with open(local, "rb") as f:
                items.append((self._rel(self._map.ci_path(target)), f.read()))
        return self._ci.write_files(items)

    def pull_dir(self, host_dir: str, local_dir: str, **kw) -> list[dict]:
        self._ensure_ready()
        st = {"identifier": self._identifier, "region": self._region, "session_id": self._ci.session_id,
              "home": self._ci.home, "root": self._map.root, "prefixes": self._map.prefixes}
        return cf.pull_dir(st, host_dir, local_dir, **kw)


class AgentCoreCIProvider(TerminalEnvironmentProvider):
    name = NAME
    display_name = "AgentCore Code Interpreter"
    is_remote = True                        # 命令不在宿主上跑：系统提示不给宿主 OS/cwd 信息
    is_container = True                     # 独立文件系统
    session_isolated_when_nonpersistent = False   # 不按名字恢复会话，每个环境对象自己 start
    supports_streams = False                # CI 没有可长期保持 stdin/stdout 的 exec 通道
    serves_hosted_scopes = False

    @property
    def description(self) -> str:
        return "Run terminal, execute_code and file tools inside an Amazon Bedrock AgentCore Code Interpreter session."

    @property
    def skip_container_guards(self) -> bool:
        return False                        # 保留危险命令审批(沙箱里也可能 curl 到外网/删工作区)

    @property
    def cache_path_base(self):
        return None                         # 路径映射保证宿主路径在 CI 里同样有效

    @property
    def default_cwd(self):
        return os.path.join(_hermes_home(), "workspace")   # 宿主视角路径，CI 里映射到 hroot 下

    @property
    def strip_env_keys(self) -> frozenset:
        # 本后端没有自己的厂商令牌：调 CI 用的是 Runtime 执行角色(实例凭证，不在环境变量里由插件引入)。
        # 不能把 AWS_* 列进来：shim 给 SigV4 MCP 代理子进程显式传 AWS_* 环境变量，剥掉会让企业 MCP 全部失效；
        # 且模型写的命令根本不在本机执行，看不到 Runtime 进程环境。
        return frozenset()

    @property
    def env_description(self) -> str:
        return ("an Amazon Bedrock AgentCore Code Interpreter sandbox (Amazon Linux 2023 aarch64, user genesis1ptools, "
                "Python 3 with pandas/matplotlib/openpyxl; no access to the agent host, its credentials or mounts)")

    def is_available(self) -> bool:
        return importlib.util.find_spec("boto3") is not None     # 不发网络请求

    def probe(self):
        return ("ready", "") if self.is_available() else ("unavailable", "boto3 is not installed")

    def setup_instructions(self):
        return ["Set HERMES_CI_IDENTIFIER to a Code Interpreter id (default aws.codeinterpreter.v1) and grant the "
                "runtime role bedrock-agentcore:{Start,Stop}CodeInterpreterSession + InvokeCodeInterpreter."]

    def create_environment(self, *, cwd, timeout, task_id="default", image=None, container_config=None, **kwargs):
        home = _hermes_home()
        prefixes = [p for p in _env("HERMES_CI_MAP_PREFIXES", "/mnt").split(":") if p]
        sync_dirs = [p for p in _env("HERMES_CI_SYNC_DIRS", os.path.join(home, "workspace", "inbox")).split(":") if p]
        return AgentCoreCIEnvironment(
            cwd=cwd or self.default_cwd, timeout=timeout, task_id=task_id or "default",
            identifier=_env("HERMES_CI_IDENTIFIER", "aws.codeinterpreter.v1"),
            region=_env("HERMES_CI_REGION", _env("AWS_REGION", "us-east-1")),
            session_timeout=int(_env("HERMES_CI_SESSION_TIMEOUT", "3600")),
            map_prefixes=prefixes, sync_dirs=sync_dirs, home_overlay=_env("HERMES_CI_HOME_OVERLAY"),
            persist_env=bool(kwargs.get("persist_env", True)), task_dirs=_env("HERMES_CI_TASK_DIRS"))


def register(ctx):
    ctx.register_terminal_environment_provider(AgentCoreCIProvider())
