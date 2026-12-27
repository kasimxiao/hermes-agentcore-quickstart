"""AgentCore Code Interpreter 传输层(只依赖 boto3，不 import Hermes)：插件与 shim 共用。

* CISession：一个 Code Interpreter 会话的 start/stop/invoke 封装(每次调用都新建客户端，凭证来自进程内共享缓存
  SharedCredentials：按会话绑定(epoch)区分快照前后的凭证、跨进程串行取、有限重试)，executeCommand 结果归一化
  (PTY 的 \\r\\n → \\n，stdout+stderr 合并)。
* PathMap：Hermes 看到的"宿主路径"(HERMES_HOME、/mnt/...)与 CI 里实际路径(<CI 家目录>/hroot/<宿主路径>)双向映射。
  CI 的 writeFiles/readFiles 只接受家目录下的相对路径、沙箱用户也写不了 /mnt，所以没法用相同绝对路径，只能映射。
* 守护进程(DAEMON_SRC/CLIENT_SRC)：实测 executeCommand / startCommandExecution 返回时会杀掉该次调用派生的全部进程
  (nohup、setsid 都活不下来)，只有"仍在运行的任务"的子进程能存活 → 用一个常驻 startCommandExecution 任务做守护进程，
  含后台 `&` 的命令交给它执行，后台子进程就挂在常驻任务下，跨调用存活。
* shim 辅助：sessions_state / push_files / pull_dir / pull_outbox(读插件写的会话状态文件，直接调 CI API)。
"""
from __future__ import annotations

import json
import os
import posixpath
import re
import shlex
import threading
import time
import urllib.parse
import uuid

ROOT_NAME = "hroot"                  # CI 家目录下的映射根
CTL_DIR = ".hermes-ci"               # 守护进程/暂存脚本目录(在映射根下)
INLINE_MAX = 32 * 1024               # 超过就先 writeFiles 暂存再执行(实测 ~1 MB 的命令文本会让调用挂起)
WRITE_BATCH_BYTES = 8 * 1024 * 1024  # 每次 writeFiles 的总字节
READ_BATCH_BYTES = 16 * 1024 * 1024  # readFiles 单次回读上限保守值(实测上限约 24 MiB)
NODAEMON = "__HERMES_CI_NODAEMON__"
TRACE = os.environ.get("HERMES_CI_TRACE") == "1"
RC_TRAILER = "__HERMES_CI_RC__"


class CIError(RuntimeError):
    pass


class CISessionGone(CIError):
    """会话已超时/被停止/不存在：调用方应重建会话(命令没有执行)。"""


_GONE_RE = re.compile(r"(not\s*found|expired|terminat|does not exist|no longer|is not active|closed|stopped)", re.I)
_THROTTLE = {"ThrottlingException", "ServiceQuotaExceededException", "TooManyRequestsException"}


# ------------------------------------------------------------------ 凭证(进程内共享 + 跨进程串行取)
# 实测：AgentCore V2 microVM 里凭证来自实例元数据服务(botocore iam-role，IMDSv2)，
# 并发取凭证会大量超时：同时 10 路取约 10% 失败、20 路 63%、30 路 69%(与 CPU 负载无关)；调大超时只把失败变成十几秒的等待。
# 原来每次调 AWS 都新建 Session → 每次都重新取 → 5 个对话同时执行代码就出现 NoCredentialsError。
# 改为：每个进程只保留一份可自动刷新的凭证(RefreshableCredentials，botocore 内部对刷新加锁)，
# 真正去元数据服务取的那一下用文件锁在整台 VM 内串行(shim / 网关内的插件 / ent_tools 共用一把锁)并有限重试。
# V2 快照恢复：快照前取到的是不带会话上下文键的执行角色凭证 → 用 epoch(当前绑定的会话 sid)区分，sid 变了就重新取。
# 客户端仍然每次调用时新建(只是把已取到的凭证传进去)，不跨快照保留任何客户端对象。
CRED_LOCK = os.environ.get("ENT_CRED_LOCK", "/tmp/.ent-aws-cred.lock")
CRED_TRIES = 6


class SharedCredentials:
    def __init__(self, epoch_fn=None):
        self._epoch_fn = epoch_fn or (lambda: None)
        self._lock = threading.Lock()
        self._creds, self._epoch = None, object()
        self.stats = {"resolves": 0, "retries": 0, "failures": 0, "method": None}

    def invalidate(self):
        with self._lock:
            self._creds = None

    def _flock(self):
        import fcntl

        class _L:
            def __enter__(s):
                s.f = None
                try:
                    fd = os.open(CRED_LOCK, os.O_RDWR | os.O_CREAT, 0o666)
                    s.f = os.fdopen(fd, "r+")
                    fcntl.flock(s.f, fcntl.LOCK_EX)
                except OSError:              # 锁文件不可用就不串行(退化为原行为)，不影响取凭证本身
                    s.f = None
                return s

            def __exit__(s, *a):
                if s.f:
                    try:
                        fcntl.flock(s.f, fcntl.LOCK_UN)
                    finally:
                        s.f.close()
        return _L()

    def _resolve_once(self):
        """默认凭证链取一次(k8s / 本机 / IRSA 同样适用)；返回 botocore Credentials 或 None"""
        import botocore.session
        with self._flock():
            return botocore.session.Session().get_credentials()

    def _resolve(self):
        delay, last = 0.2, None
        for i in range(CRED_TRIES):
            try:
                c = self._resolve_once()
                if c is not None and c.get_frozen_credentials().access_key:
                    self.stats["resolves"] += 1
                    self.stats["method"] = getattr(c, "method", None)
                    return c
            except Exception as e:  # noqa: BLE001  CredentialRetrievalError / 连接错误：退避重试
                last = e
            self.stats["retries"] += 1
            time.sleep(delay); delay = min(delay * 2, 2.0)
        self.stats["failures"] += 1
        from botocore.exceptions import NoCredentialsError
        if last is not None:
            raise NoCredentialsError() from last
        raise NoCredentialsError()

    def _wrap(self, c):
        """元数据凭证是 RefreshableCredentials：换成刷新时走本类(带锁/重试)的同类对象；静态凭证原样用"""
        from botocore.credentials import RefreshableCredentials
        if not isinstance(c, RefreshableCredentials) or getattr(c, "_expiry_time", None) is None:
            return c

        def meta(x):
            f = x.get_frozen_credentials()
            return {"access_key": f.access_key, "secret_key": f.secret_key, "token": f.token,
                    "expiry_time": x._expiry_time.isoformat()}
        return RefreshableCredentials.create_from_metadata(
            metadata=meta(c), refresh_using=lambda: meta(self._resolve()), method="ent-shared:" + str(c.method))

    def get(self):
        ep = self._epoch_fn()
        with self._lock:
            if self._creds is None or ep != self._epoch:
                self._creds, self._epoch = self._wrap(self._resolve()), ep
            return self._creds

    def frozen(self):
        """当前有效的冻结凭证(快到期时 botocore 自动刷新)；刷新失败抛错时作废缓存再取一次"""
        try:
            return self.get().get_frozen_credentials()
        except Exception:  # noqa: BLE001
            self.invalidate()
            return self.get().get_frozen_credentials()


def _epoch_from_file():
    p = os.environ.get("HERMES_CI_CRED_EPOCH_FILE", "")
    if not p:
        return None
    try:
        with open(p) as f:
            return f.read().strip()
    except OSError:
        return ""


_SHARED = None
_SHARED_LOCK = threading.Lock()


def shared_credentials(epoch_fn=None) -> SharedCredentials:
    """进程级单例；epoch_fn 默认读 HERMES_CI_CRED_EPOCH_FILE(shim 写的 .sid：会话绑定后内容变化 → 重新取会话凭证)"""
    global _SHARED
    with _SHARED_LOCK:
        if _SHARED is None:
            _SHARED = SharedCredentials(epoch_fn or _epoch_from_file)
        return _SHARED


def aws_client(svc: str, region: str, config=None, creds: SharedCredentials | None = None):
    """新建客户端，但凭证来自共享缓存(不再每次都打元数据服务)"""
    import boto3
    f = (creds or shared_credentials()).frozen()
    return boto3.Session(region_name=region, aws_access_key_id=f.access_key, aws_secret_access_key=f.secret_key,
                         aws_session_token=f.token).client(svc, config=config)


def _is_cred_error(exc) -> bool:
    """签名前就失败的凭证错误：请求根本没发出去，重试是安全的(executeCommand 也不会被执行两次)"""
    try:
        from botocore.exceptions import NoCredentialsError, CredentialRetrievalError
        return isinstance(exc, (NoCredentialsError, CredentialRetrievalError))
    except Exception:  # noqa: BLE001
        return False


def _client(region: str, read_timeout: float = 120, attempts: int = 3):
    from botocore.config import Config
    return aws_client("bedrock-agentcore", region,
                      Config(connect_timeout=10, read_timeout=read_timeout,
                             retries={"mode": "standard", "max_attempts": attempts}))


def _err_code(exc) -> str:
    return str(getattr(exc, "response", {}).get("Error", {}).get("Code", "")) if hasattr(exc, "response") else ""


def _is_gone(exc) -> bool:
    code = _err_code(exc)
    if code == "ResourceNotFoundException":
        return True
    return code in ("ValidationException", "ConflictException") and bool(_GONE_RE.search(str(exc)))


def normalize(text: str) -> str:
    # executeCommand 跑在 PTY 上：行尾被行规程改成 \r\n
    return (text or "").replace("\r\n", "\n")


class CISession:
    def __init__(self, identifier: str, region: str, *, session_id: str | None = None,
                 timeout_s: int = 3600, name: str | None = None):
        self.identifier, self.region, self.session_id = identifier, region, session_id
        self.timeout_s, self.name = int(timeout_s), name
        self.home = None
        self.started_at = None

    # ---- 生命周期
    def start(self) -> str:
        kw = {"codeInterpreterIdentifier": self.identifier, "sessionTimeoutSeconds": self.timeout_s}
        if self.name:
            kw["name"] = self.name[:100]
        t0 = time.time()
        c = _client(self.region, 60)
        t1 = time.time()
        r = c.start_code_interpreter_session(**kw)
        self.session_id, self.started_at = r["sessionId"], time.time()
        self.start_timing = {"client_s": round(t1 - t0, 3), "api_s": round(self.started_at - t1, 3)}
        import sys                       # 每个会话一行(stderr → Runtime 日志)，排查建会话慢
        sys.stderr.write(f"[agentcore_ci] start session {self.session_id} client {t1 - t0:.3f}s "
                         f"api {self.started_at - t1:.3f}s\n")
        return self.session_id

    def stop(self) -> bool:
        """True=已停止或本来就不在了；其他错误抛出(沙箱可能还活着)"""
        if not self.session_id:
            return True
        try:
            _client(self.region, 30).stop_code_interpreter_session(
                codeInterpreterIdentifier=self.identifier, sessionId=self.session_id)
        except Exception as e:  # noqa: BLE001
            if not _is_gone(e):
                raise
        return True

    # ---- 调用
    def invoke(self, name: str, args: dict, *, read_timeout: float = 120, attempts: int = 3) -> dict:
        """返回最后一个事件的 result；会话失效抛 CISessionGone；限流自己退避重试(未执行，安全)"""
        delay = 0.5
        for i in range(8):
            try:
                r = _client(self.region, read_timeout, attempts).invoke_code_interpreter(
                    codeInterpreterIdentifier=self.identifier, sessionId=self.session_id, name=name, arguments=args)
                result = None
                for ev in r["stream"]:
                    if "result" in ev:
                        result = ev["result"]
                    else:                                    # 流内异常事件，如 {"validationException": {...}}
                        k = next(iter(ev), "")
                        msg = json.dumps(ev, default=str)[:500]
                        if "resourceNotFound" in k or _GONE_RE.search(msg):
                            raise CISessionGone(msg)
                        raise CIError(msg)
                if result is None:
                    raise CIError(f"{name}: empty response stream")
                return result
            except (CIError, CISessionGone):
                raise
            except Exception as e:  # noqa: BLE001
                code = _err_code(e)
                if _is_gone(e):
                    raise CISessionGone(f"{code}: {e}") from e
                if code in _THROTTLE and i < 7:
                    time.sleep(delay); delay = min(delay * 2, 8); continue
                if _is_cred_error(e) and i < 3:          # 签名前失败、请求未发出：作废凭证缓存后重试
                    shared_credentials().invalidate()
                    time.sleep(delay); delay = min(delay * 2, 8); continue
                raise CIError(f"{name} failed: {e!r}"[:800]) from e
        raise CIError(f"{name}: throttled")

    def run(self, command: str, timeout: float = 120) -> tuple[str, int]:
        """executeCommand → (合并后的输出, 退出码)。executeCommand 不可重放，只做限流重试(attempts=1)"""
        t0 = time.time()
        try:
            res = self.invoke("executeCommand", {"command": command}, read_timeout=timeout + 30, attempts=1)
        finally:
            if TRACE:
                import sys
                sys.stderr.write(f"[ci-trace] {time.time() - t0:6.3f}s {threading.current_thread().name[:18]:18} "
                                 f"{command[:110]!r}\n")
        sc = res.get("structuredContent") or {}
        if not sc and res.get("isError"):
            raise CIError("executeCommand: " + " ".join(c.get("text", "") for c in res.get("content", []))[:500])
        out = (sc.get("stdout") or "") + (sc.get("stderr") or "")
        if not out:
            out = "".join(c.get("text", "") for c in res.get("content", []) if c.get("type") == "text")
        rc = sc.get("exitCode")
        if rc is None:
            rc = 1 if res.get("isError") else 0
        return normalize(out), int(rc)

    def start_task(self, command: str) -> str:
        res = self.invoke("startCommandExecution", {"command": command}, attempts=1)
        tid = (res.get("structuredContent") or {}).get("taskId")
        if not tid:
            raise CIError(f"startCommandExecution: no taskId: {json.dumps(res, default=str)[:300]}")
        return tid

    def get_task(self, task_id: str) -> dict:
        return self.invoke("getTask", {"taskId": task_id}).get("structuredContent") or {}

    def resolve_home(self) -> str:
        out, rc = self.run('printf "%s" "$HOME"', 30)
        self.home = out.strip() or "/opt/amazon/genesis1p-tools/var"
        return self.home

    # ---- 文件(路径必须是家目录下的相对路径)
    def write_files(self, items: list[tuple[str, bytes]]) -> int:
        batch, size, n = [], 0, 0

        def flush():
            nonlocal batch, size
            if batch:
                res = self.invoke("writeFiles", {"content": batch}, read_timeout=300)
                if res.get("isError"):
                    raise CIError("writeFiles: " + json.dumps(res, default=str)[:400])
            batch, size = [], 0
        for rel, data in items:
            if size and size + len(data) > WRITE_BATCH_BYTES:
                flush()
            batch.append({"path": rel, "blob": data}); size += len(data); n += 1
        flush()
        return n

    def read_files(self, rels: list[str]) -> dict[str, bytes]:
        """readFiles：有一个不存在整批失败 → 调用方保证都存在。text 类型按 utf-8 编回字节"""
        out = {}
        for i in range(0, len(rels), 20):
            chunk = rels[i:i + 20]
            res = self.invoke("readFiles", {"paths": chunk}, read_timeout=300)
            if res.get("isError"):
                raise CIError("readFiles: " + json.dumps(res, default=str)[:400])
            for b in res.get("content", []):
                r = b.get("resource") or {}
                uri = r.get("uri", "")
                rel = uri[len("file:///"):] if uri.startswith("file:///") else uri
                rel = urllib.parse.unquote(rel)          # 实测 uri 是百分号编码的(中文/空格文件名)
                data = r["blob"] if r.get("blob") is not None else (r.get("text") or "").encode("utf-8")
                out[rel] = data
        return out


# ------------------------------------------------------------------ 路径映射
class PathMap:
    """宿主路径前缀 P ↔ CI 路径 R+P。命令文本里出现的 P(前一个字符不是路径字符)替换成 R+P；输出里的 R+P 换回 P"""

    def __init__(self, ci_root: str, prefixes):
        self.root = ci_root.rstrip("/")
        ps = sorted({p.rstrip("/") for p in prefixes if p and p.startswith("/") and p.rstrip("/")}, key=len, reverse=True)
        self.prefixes = ps
        self._fwd = re.compile(r"(?<![\w.~/$-])(" + "|".join(re.escape(p) for p in ps) + r")(?=/|$|[^\w.-])") if ps else None

    def to_ci(self, text: str) -> str:
        return self._fwd.sub(lambda m: self.root + m.group(1), text) if self._fwd else text

    def to_host(self, text: str) -> str:
        for p in self.prefixes:
            text = text.replace(self.root + p, p)
        return text

    def ci_path(self, host_path: str) -> str:
        return self.root + host_path if host_path.startswith("/") else host_path

    def covers(self, host_path: str) -> bool:
        return any(host_path == p or host_path.startswith(p + "/") for p in self.prefixes)


# execute_code 把代码以 base64 stdin 写到远程内核的 cell 请求文件 / 单次脚本里。终端命令文本会做路径映射，
# 这两类"代码文件"也要做，否则代码里写的宿主绝对路径(如 /opt/data/ent-home/workspace/outbox)在沙箱里不存在。
# 只匹配这两种写入，write_file 等文件内容不改
_CODE_SHIP = re.compile(r"base64 -d > '?[^\s']*/(?:hermes_rkernel_[0-9a-f]+/cells/cell_req_\d+\.json|hermes_exec_[0-9a-f]+/script\.py)'?")


def map_code_ship(cmd: str, stdin_data, pm: "PathMap"):
    """cmd 是 execute_code 的代码写入时，返回路径映射后的 stdin(base64)；否则原样返回"""
    if not stdin_data or not pm.prefixes or not _CODE_SHIP.search(cmd or ""):
        return stdin_data
    import base64
    try:
        text = base64.b64decode(stdin_data).decode("utf-8")
    except Exception:  # noqa: BLE001
        return stdin_data
    mapped = pm.to_ci(text)
    return stdin_data if mapped == text else base64.b64encode(mapped.encode("utf-8")).decode("ascii")


def overlay_files(overlay_dir: str, ci_home: str, max_bytes: int = 50 * 1024 * 1024) -> list[tuple[str, str]]:
    """家目录覆盖层：overlay_dir/<相对路径> → <CI 家目录>/<相对路径>。返回 [(宿主文件, CI 绝对路径)]，跳过符号链接/超大文件"""
    out = []
    if not overlay_dir or not os.path.isdir(overlay_dir) or not ci_home:
        return out
    base = ci_home.rstrip("/")
    for dirpath, dirnames, filenames in os.walk(overlay_dir):
        dirnames[:] = sorted(d for d in dirnames if d != "__pycache__")
        for fn in sorted(filenames):
            p = os.path.join(dirpath, fn)
            try:
                if os.path.islink(p) or not os.path.isfile(p) or os.path.getsize(p) > max_bytes:
                    continue
            except OSError:
                continue
            rel = os.path.relpath(p, overlay_dir).replace(os.sep, "/")
            if rel.startswith("../") or rel.startswith(ROOT_NAME + "/"):     # 不允许覆盖映射根
                continue
            out.append((p, f"{base}/{rel}"))
    return out


def has_background(script: str) -> bool:
    """脚本里有没有后台 `&`(排除 &&、>&、&>、|&、<&)。误判只多走一跳守护进程，不影响正确性"""
    return re.search(r"(?<![&|<>])&(?![&>])", script) is not None


# ------------------------------------------------------------------ 守护进程(在 CI 里运行，只用标准库)
DAEMON_SRC = r'''
import json, os, select, signal, socket, subprocess, sys, threading, time
SOCK = sys.argv[1]
try:
    import ctypes; ctypes.CDLL(None).prctl(36, 1, 0, 0, 0)     # PR_SET_CHILD_SUBREAPER：孤儿进程挂到本进程
except Exception:
    pass
def reaper():
    while True:                                                 # 回收已退出的孤儿(只回收非直接子进程的僵尸)
        time.sleep(2)
        try:
            for d in os.listdir("/proc"):
                if d.isdigit():
                    try:
                        st = open(f"/proc/{d}/stat").read().rsplit(")", 1)[1].split()
                        if st[0] == "Z" and int(st[1]) == os.getpid() and int(d) not in LIVE:
                            os.waitpid(int(d), os.WNOHANG)
                    except Exception:
                        pass
        except Exception:
            pass
LIVE = set()
def handle(conn):
    p = None
    try:
        req = json.loads(conn.makefile("rb").readline())
        if req.get("ping"):
            conn.sendall(b"pong\n"); return
        p = subprocess.Popen(req["argv"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                             start_new_session=True, cwd=req.get("cwd") or None)
        LIVE.add(p.pid)
        fd = p.stdout.fileno(); idle_after = None
        while True:
            r, _, _ = select.select([fd], [], [], 0.1)
            if r:
                b = os.read(fd, 65536)
                if not b:
                    break
                conn.sendall(b); idle_after = None
                continue
            if p.poll() is not None:                            # 主进程已退出：后台孙进程可能还占着管道，空闲 0.3 s 即收尾
                idle_after = idle_after or time.time()
                if time.time() - idle_after > 0.3:
                    break
        rc = p.wait()
        conn.sendall(("\n%s%d\n" % (RC, rc)).encode())
    except (BrokenPipeError, ConnectionResetError):
        if p and p.poll() is None:
            try: os.killpg(p.pid, signal.SIGTERM)
            except Exception: pass
    except Exception as e:
        try: conn.sendall(("\ndaemon error: %r\n%s1\n" % (e, RC)).encode())
        except Exception: pass
    finally:
        if p is not None:
            try: p.stdout.close()
            except Exception: pass
            LIVE.discard(p.pid)
        conn.close()
RC = "__HERMES_CI_RC__"
try: os.unlink(SOCK)
except FileNotFoundError: pass
os.umask(0o077)
s = socket.socket(socket.AF_UNIX); s.bind(SOCK); s.listen(64)
threading.Thread(target=reaper, daemon=True).start()
print("hermes-ci daemon ready", flush=True)
while True:
    c, _ = s.accept()
    threading.Thread(target=handle, args=(c,), daemon=True).start()
'''

CLIENT_SRC = r'''
import json, socket, sys
sock, argv = sys.argv[1], sys.argv[2:]
s = socket.socket(socket.AF_UNIX)
try:
    s.connect(sock)
except OSError:
    sys.stdout.write("__HERMES_CI_NODAEMON__\n"); sys.exit(199)
s.sendall((json.dumps({"ping": True} if argv == ["--ping"] else {"argv": argv}) + "\n").encode())
tail, RC = b"", b"\n__HERMES_CI_RC__"
out = sys.stdout.buffer
while True:
    d = s.recv(65536)
    if not d:
        break
    tail += d
    if len(tail) > 256:                                        # 尾部留着找退出码，其余直接输出
        out.write(tail[:-256]); tail = tail[-256:]
i = tail.rfind(RC)
if i < 0:
    out.write(tail); out.flush(); sys.exit(0 if argv == ["--ping"] else 1)
out.write(tail[:i]); out.flush()
sys.exit(int(tail[i + len(RC):].strip() or 1))
'''


# ------------------------------------------------------------------ 会话状态文件(插件写，shim 读)
def state_dir(hermes_home: str) -> str:
    return os.path.join(hermes_home, "agentcore_ci", "sessions")


def write_state(hermes_home: str, key: str, state: dict) -> str:
    d = state_dir(hermes_home)
    os.makedirs(d, mode=0o700, exist_ok=True)
    p = os.path.join(d, re.sub(r"[^A-Za-z0-9_.-]", "_", key)[:120] + ".json")
    tmp = f"{p}.{os.getpid()}.{threading.get_ident()}.tmp"     # 同一会话多线程并发写(脏标记)：各用各的临时文件
    with open(tmp, "w") as f:
        json.dump(state, f)
    os.replace(tmp, p)
    return p


def remove_state(path: str | None):
    if path:
        try:
            os.remove(path)
        except FileNotFoundError:
            pass


def sessions_state(hermes_home: str) -> list[dict]:
    d, out = state_dir(hermes_home), []
    if os.path.isdir(d):
        for n in sorted(os.listdir(d)):
            if n.endswith(".json"):
                try:
                    with open(os.path.join(d, n)) as f:
                        out.append(json.load(f))
                except Exception:
                    pass
    return out


def _session_from_state(st: dict) -> tuple[CISession, PathMap]:
    s = CISession(st["identifier"], st["region"], session_id=st["session_id"])
    s.home = st["home"]
    return s, PathMap(st["root"], st["prefixes"])


def _rel(s: CISession, ci_abs: str) -> str:
    home = s.home.rstrip("/") + "/"
    if not ci_abs.startswith(home):
        raise CIError(f"{ci_abs} is outside the CI home (writeFiles/readFiles only accept home-relative paths)")
    return ci_abs[len(home):]


def push_files(state: dict, files: list[tuple[str, str]], max_bytes: int = 90 * 1024 * 1024) -> list[dict]:
    """把宿主文件推进 CI：files=[(本地文件, 宿主视角目标路径)]，落到 CI 的映射路径(模型用宿主路径就能访问)"""
    s, pm = _session_from_state(state)
    items, report = [], []
    for local, target in files:
        size = os.path.getsize(local)
        if size > max_bytes:
            report.append({"path": target, "error": "too large"}); continue
        with open(local, "rb") as f:
            items.append((_rel(s, pm.ci_path(target)), f.read()))
        report.append({"path": target, "size": size})
    s.write_files(items)
    return report


def pull_dir(state: dict, host_dir: str, local_dir: str, *, max_bytes: int = 50 * 1024 * 1024,
             known: dict | None = None, rel_map=None) -> list[dict]:
    """把 CI 里(宿主视角)host_dir 下的文件取回 local_dir；known={相对路径: (大小, mtime)} 用于跳过未变化的文件。
    rel_map(相对路径) → 本地相对路径(None = 跳过)：例如按对话分目录时把沙箱 outbox 根下的文件落到本地 outbox/<对话ID>/"""
    s, pm = _session_from_state(state)
    ci_dir = pm.ci_path(host_dir.rstrip("/"))
    out, rc = s.run(f"cd {shlex.quote(ci_dir)} 2>/dev/null && find . -type f ! -name '*.part' ! -name '*.tmp' "
                    f"-printf '%P\\t%s\\t%T@\\n'", 60)
    if rc != 0:
        return []
    want, report = [], []
    for line in out.splitlines():
        parts = line.split("\t")
        if len(parts) != 3:
            continue
        rel, size, mt = parts[0], int(parts[1]), parts[2]
        if known is not None and known.get(rel) == (size, mt):
            continue
        if rel_map is not None and rel_map(rel) is None:
            continue
        if size > max_bytes:
            report.append({"rel": rel, "error": "too large", "size": size}); continue
        want.append((rel, size, mt))
    batch, bsize = [], 0

    def flush():
        nonlocal batch, bsize
        if not batch:
            return
        data = s.read_files([_rel(s, posixpath.join(ci_dir, r)) for r, _, _ in batch])
        for r, size, mt in batch:
            key = _rel(s, posixpath.join(ci_dir, r))
            if key not in data:
                report.append({"rel": r, "error": "missing in readFiles"}); continue
            lr = rel_map(r) if rel_map is not None else r
            dst = os.path.join(local_dir, lr)
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            with open(dst + ".part", "wb") as f:
                f.write(data[key])
            os.replace(dst + ".part", dst)
            report.append({"rel": lr, "size": len(data[key]), "local": dst})
            if known is not None:
                known[r] = (size, mt)
        batch, bsize = [], 0
    for item in want:
        if bsize and bsize + item[1] > READ_BATCH_BYTES:
            flush()
        batch.append(item); bsize += item[1]
    flush()
    return report


def conversation_of(task_id: str) -> str:
    """task_id → 对话 ID(task_matches 的反向)：session:agent:main:api_server:dm:<对话ID> 或就是对话 ID"""
    t = str(task_id or "")
    return t.split(":dm:", 1)[1] if ":dm:" in t else t


def task_dirs(templates: str, task_id: str) -> list[str]:
    """HERMES_CI_TASK_DIRS(冒号分隔的宿主路径模板，可含 {conversation})→ 本会话要预建的目录；
    对话 ID 不合规(空、含 / 或 ..)时跳过含 {conversation} 的模板"""
    conv = conversation_of(task_id)
    ok = bool(re.fullmatch(r"[A-Za-z0-9_.:-]{1,120}", conv)) and conv not in (".", "..")
    out = []
    for t in [x for x in (templates or "").split(":") if x]:
        if "{conversation}" in t:
            if not ok:
                continue
            t = t.replace("{conversation}", conv)
        if t.startswith("/"):
            out.append(t)
    return out


def task_matches(task_id: str, conversation: str) -> bool:
    """Hermes API 服务的 task_id = 对话 ID(X-Hermes-Session-Id)，环境键再加前缀：session:agent:main:api_server:dm:<对话ID>"""
    t = str(task_id or "")
    return bool(conversation) and (t == conversation or t.endswith(":" + conversation))


def select_states(hermes_home: str, conversation: str | None = None, seen: dict | None = None) -> tuple[list[dict], dict]:
    """要取回的会话：conversation 不为空时只要本对话的；seen={会话 ID: 上次取回时的 exec_seq} 不为空时只要之后又执行过命令的。
    返回 (会话状态列表, 统计)"""
    all_ = sessions_state(hermes_home)
    mine = [s for s in all_ if conversation is None or task_matches(s.get("task_id"), conversation)]
    dirty = [s for s in mine if seen is None or int(s.get("exec_seq") or 0) > int(seen.get(s.get("session_id", ""), 0))]
    return dirty, {"sessions_total": len(all_), "sessions_conv": len(mine), "sessions_dirty": len(dirty)}


def pull_outbox(hermes_home: str, outbox: str | None = None, *, known: dict | None = None,
                max_bytes: int = 50 * 1024 * 1024, workers: int = 4, conversation: str | None = None,
                seen: dict | None = None, states: list[dict] | None = None,
                local_dir: str | None = None, rel_map=None) -> list[dict]:
    """shim 每轮结束、扫描 outbox 之前调用：把 CI 会话里的 <HERMES_HOME>/workspace/outbox 取回本地同名目录。
    conversation / seen：只取本对话、且自上次取回后执行过命令的会话(见 select_states；都不传 = 所有会话，旧行为)。
    known={会话 ID: {相对路径: (大小, mtime)}}(调用方跨轮保存)：只取新增/变化的文件，旧文件不会每轮重新落盘、被当成新文件。
    seen 在取回成功后更新为该会话当时的 exec_seq。多个会话并行取(每个会话一次 find + 按需 readFiles)。
    local_dir / rel_map：取回到哪个本地目录、相对路径怎么换(默认 = 同名目录、原样)，见 pull_dir。"""
    outbox = outbox or os.path.join(hermes_home, "workspace", "outbox")
    if states is None:
        states, _ = select_states(hermes_home, conversation, seen)

    def one(st):
        sid = st.get("session_id", "")
        k = None if known is None else known.setdefault(sid, {})
        try:
            r = pull_dir(st, outbox, local_dir or outbox, max_bytes=max_bytes, known=k, rel_map=rel_map)
            if seen is not None:
                seen[sid] = int(st.get("exec_seq") or 0)
            return r
        except CISessionGone:
            if seen is not None:
                seen[sid] = int(st.get("exec_seq") or 0)
            return []
        except Exception as e:  # noqa: BLE001
            return [{"session": st.get("session_id"), "error": repr(e)[:300]}]
    if len(states) <= 1 or workers <= 1:
        return [x for st in states for x in one(st)]
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=min(workers, len(states))) as ex:
        return [x for r in ex.map(one, states) for x in r]


def new_marker() -> str:
    return "hci-" + uuid.uuid4().hex[:16]


def marker_pattern(marker: str) -> str:
    """pkill -f 的模式：方括号让 pkill 所在的 sh 命令行不匹配自己"""
    return f"{marker[:4]}[{marker[4]}]{marker[5:]}"

