"""Hermes Agent 适配层(shim)：让 Hermes Agent v0.23.x 镜像(含客户自行轻改的版本)不改一行就跑在 AgentCore Runtime V2 上，并接入企业能力。

职责
  1. AgentCore HTTP 契约：0.0.0.0:8080 GET /ping、POST /invocations(按 action 分发)
  2. 配置合并：岗位(ENT_ROLE) + 企业 org 配置(S3 只读挂载 /mnt/org-common、/mnt/org-role 下的 skills/ 与 mcp.yaml)
     + 个人配置(HERMES_HOME/ent/personal-mcp.yaml，按岗位外联策略过滤) → HERMES_HOME/config.yaml
  3. 个人数据：HERMES_HOME 在 VM 本地盘 /opt/data/ent-home；每轮结束后台把 state.db(sqlite backup)、个人 skills、
     记忆、个人 MCP 配置做两级备份：会话存储 /mnt/home/hermes-ckpt/(热) 和 s3://<桶>/users/<sid>/backup/(持久)；
     新 VM 先从检查点恢复，检查点没有(发版/14 天空闲后会话存储被重置)再从 S3 恢复
  4. 个人凭证：Secrets Manager <ENT_SECRET_PREFIX>/<sid>/mcp(JSON: {VAR: value}) → 写入 HERMES_HOME/.env，供 ${VAR} 引用
  5. 防篡改：后台每 20 s 校验 config.yaml，与 shim 生成的不一致(被 agent 改了)就改回；org 配置变化(热发布)也在此生效
  6. k8s 兼容：不设 ENT_SESSION_HOME 时，HERMES_HOME=/opt/data、容器启动即拉起网关(与原镜像行为一致)
  7. 附件 / 生成文件：本轮附件(s3 users/<sid>/inbox/...，只认本 sid 前缀)拉到 HERMES_HOME/workspace/inbox/ 并在消息里
     附上本地路径(图片同时以 image_url 内联给模型)。生成文件按对话隔离：每个对话一个目录
     workspace/outbox/<对话ID>/(每轮系统提示告诉模型本对话写哪里；Code Interpreter 沙箱里同一路径)，每轮结束只把
     本对话目录里本轮新增/变化的文件传到 s3 users/<sid>/outbox/<对话ID>/ 并在回复元数据 files 里列出
  8. 流式：body.stream=true 时 /invocations 回 text/event-stream，透传 Hermes chat completions(stream:true) 的增量
     文本与 hermes.tool.progress 工具事件，最后一个事件 done 带元数据(文件列表、用时)。只用 Hermes 公开接口
  9. 代码执行隔离(ENT_TERMINAL_BACKEND=agentcore_ci)：config 写 terminal.backend + plugins.enabled，并把镜像内
     终端后端插件复制到 HERMES_HOME/plugins/(都在 build_config 里，防篡改对账每 20 s 重写时一并校验)；terminal /
     execute_code / 文件工具 / skill 脚本改在 AgentCore Code Interpreter 会话里执行。每轮结束只在"本对话的 CI 会话
     自上次取回后执行过命令"(插件写的脏标记 exec_seq)时才把沙箱内 outbox 取回(ci_files.pull_outbox)，再走原来的
     outbox 上传；不调工具的普通对话不碰 Code Interpreter。附件(workspace/inbox)由插件每条命令前增量推入沙箱
 10. 配置覆盖：ENT_CONFIG_OVERLAY(镜像内 YAML，默认 /opt/ent/config-overlay.yaml)、<org-common>/hermes-config.yaml、
     <org-role>/hermes-config.yaml 依次深度合并到生成的 config.yaml 上(字典递归合并，其余值整体替换)，用于保留客户自己的 Hermes 配置
 11. 分段计时：每轮回复元数据 meta.seg 记录 收到请求→读完 body→ensure→组装→扫描 outbox→Hermes 响应头/首字/结束
     →取回→上传 各点相对"收到请求"的秒数；meta.bg 记录请求到达时后台备份/对账是否在跑、1 分钟负载

AgentCore V2 关键约束(都实测过)
  - microVM 从"无会话时拍的快照"恢复；/mnt/* 挂载与会话凭证(带 aws:AgentCoreRuntimeSourceSid)都只在首个请求时才有
    → 真正的网关必须在首个请求、挂载就绪后才启动(state.db 路径固定为 HERMES_HOME/state.db，网关启动即打开)
    → 快照前先起网关并保持运行(进程随快照保存)，跑一轮热身；首个请求时只灌入用户数据、重写配置，网关不重启
  - 凭证来自实例元数据服务(iam-role)：快照前是执行角色凭证，首个请求后才带会话上下文键 → 共享凭证缓存按 sid 分代
    (SharedCredentials，ci_files.py)：sid 变了就重新取；客户端每次调用时新建，只复用已取到的凭证
  - 元数据服务并发取凭证会大量超时(10 路并发约 10% 失败、20 路 63%)：一个进程一份凭证、整台 VM 文件锁串行取
  - 停止会话时平台先摘掉会话存储再发 SIGTERM：最终备份只写 S3(此时写会话存储里的检查点必然失败)
"""
import gzip, hashlib, io, json, os, re, secrets, shutil, signal, sqlite3, subprocess, tarfile, threading, time
import urllib.error, urllib.parse, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

T_BOOT = time.time()
# 元数据服务取凭证：botocore 默认超时 1 s、只试 1 次。放宽一点(子进程/网关/MCP 代理继承)；主要靠共享缓存 + 串行取
os.environ.setdefault("AWS_METADATA_SERVICE_TIMEOUT", "2")
os.environ.setdefault("AWS_METADATA_SERVICE_NUM_ATTEMPTS", "3")
REGION = os.environ.get("AWS_REGION", "us-east-1")
MODEL = os.environ.get("ENT_MODEL", "global.anthropic.claude-sonnet-4-6")
# 模型供应商：bedrock(默认，走执行角色) | Hermes 支持的任意供应商(openrouter/anthropic/deepseek/gemini/custom...)
MODEL_PROVIDER = os.environ.get("ENT_MODEL_PROVIDER", "bedrock").strip() or "bedrock"
MODEL_BASE_URL = os.environ.get("ENT_MODEL_BASE_URL", "").strip()          # custom/OpenAI 兼容端点
MODEL_SECRET = os.environ.get("ENT_MODEL_SECRET", "").strip()              # Secrets Manager：JSON {"环境变量名": "值"}
ORG_SECRET = os.environ.get("ENT_ORG_SECRET", "").strip()                  # 企业共用的变量(如企业 MCP 的服务令牌)，格式同上
MODEL_CONTEXT = os.environ.get("ENT_MODEL_CONTEXT_LENGTH", "").strip()
# 镜像里自带的 skill 目录(如 /opt/hermes/skills，或你改造时加的目录)，冒号分隔；以只读外部目录加载，不复制进个人目录。默认不加载
IMAGE_SKILLS = [x for x in os.environ.get("ENT_IMAGE_SKILLS", "").split(":") if x.strip()]
SECRET_PREFIX = os.environ.get("ENT_SECRET_PREFIX", "hermes-qs/users").rstrip("/")
CONFIG_OVERLAY = os.environ.get("ENT_CONFIG_OVERLAY", "/opt/ent/config-overlay.yaml")
ROLE = os.environ.get("ENT_ROLE", "default")
BUCKET = os.environ.get("ENT_BUCKET", "")
SESSION_HOME = os.environ.get("ENT_SESSION_HOME", "")          # AgentCore：会话存储挂载点，如 /mnt/home
ORG_COMMON = os.environ.get("ENT_ORG_COMMON", "/mnt/org-common")
ORG_ROLE = os.environ.get("ENT_ORG_ROLE", "/mnt/org-role")
POLICY = json.loads(os.environ.get("ENT_PERSONAL_MCP_POLICY", '{"mode": "disabled"}'))
STDIO_ALLOW = [x for x in os.environ.get("ENT_STDIO_ALLOW", "/opt/ent/proxy/bin/mcp-proxy-for-aws").split(":") if x]
PREWARM = os.environ.get("ENT_PREWARM", "1") == "1"
# 终端后端：local(默认，与原镜像一致) | agentcore_ci(插件，代码在 AgentCore Code Interpreter 执行)
TERMINAL_BACKEND = os.environ.get("ENT_TERMINAL_BACKEND", "local").strip() or "local"
PLUGIN_SRC = os.environ.get("ENT_PLUGIN_SRC", "/opt/ent/hermes-plugins")    # 镜像内插件目录(只读源)
ENT_PY = "/opt/ent/venv/bin/python"
PROXY = "/opt/ent/proxy/bin/mcp-proxy-for-aws"
GW = "http://127.0.0.1:8642"
KEY = secrets.token_hex(16)
# VM 标识：快照前生成的随机数会被所有克隆 VM 继承(实测)，所以在 VM 收到第一个请求时重新生成(rekey_vm_id)
VM_ID = secrets.token_hex(6)
_vm_rekeyed = threading.Event()


def rekey_vm_id():
    global VM_ID
    if not _vm_rekeyed.is_set():
        _vm_rekeyed.set()
        old, VM_ID = VM_ID, secrets.token_hex(6)
        print(f"[shim vm={VM_ID}] vm id (snapshot vm id {old})", flush=True)
ORG_PREFIX = "org-"
CKPT = os.path.join(SESSION_HOME, "hermes-ckpt") if SESSION_HOME else ""
# 活数据放 VM 本地盘：会话存储是 NFSv4 导出，文件一律显示为 uid 0，Hermes 的 gateway.lock 属主检查
# (gateway/runtime_ownership.py)会拒绝(网关以 hermes 用户运行)；SQLite 也不宜放 nocto 的 NFS 上 → 会话存储只放检查点
HOME_DIR = "/opt/data/ent-home" if SESSION_HOME else os.environ.get("HERMES_HOME", "/opt/data")
WORKSPACE = os.path.join(HOME_DIR, "workspace")
INBOX = os.path.join(WORKSPACE, "inbox")             # 用户上传的附件(本轮拉取)
OUTBOX = os.path.join(WORKSPACE, "outbox")           # 约定：agent 生成给用户的文件写这里(org-file-delivery skill + 系统提示)
MAX_ATT_BYTES = 20 * 1024 * 1024
MAX_OUT_BYTES = 50 * 1024 * 1024
IMG_EXT = {".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg"}


def conv_ok(conv):
    """对话 ID 允许的字符(也是本地目录名、S3 key 的一段)：不能是 . / .. 之类纯点"""
    return bool(re.fullmatch(r"[A-Za-z0-9_.:-]{1,120}", conv or "")) and not re.fullmatch(r"\.+", conv)


def conv_outbox(conv):
    """本对话的生成文件目录(按对话隔离，同一用户并发的多个对话互不串文件)"""
    return os.path.join(OUTBOX, conv)


def file_hint(conv):
    """每轮随请求带给 Hermes 的系统提示(OpenAI 兼容 system 消息 → Hermes 的 ephemeral system prompt，不进历史、不改 Hermes)。
    交付目录按对话给出：模型每轮都看到本对话该写哪里(企业 skill org-file-delivery 也按此约定)"""
    d = conv_outbox(conv)
    h = (f"[企业文件约定] 用户上传的附件在 {INBOX}/ 下(本轮附件路径会写在用户消息里)，文档用 read_file 读取"
         f"(支持 PDF/Office/CSV)，图片已随消息内联。需要交付给用户的文件(报告/表格/演示稿等)必须写到本对话的交付目录 {d}/"
         "(目录已建好；不要写到 outbox 根目录或其他目录，用有意义的文件名，可用 python3 的 openpyxl / python-docx / "
         "python-pptx / reportlab)，系统会在本轮结束后自动附上下载链接；回复里说明生成了哪些文件即可，不要贴本地路径让用户自己去取。")
    if TERMINAL_BACKEND == "agentcore_ci":
        h += ("[执行环境] terminal / execute_code / 文件工具在隔离的代码沙箱里执行(上面的路径在沙箱里同样有效)；"
              "matplotlib 已默认配置中文字体(DejaVu Sans + Droid Sans Fallback)，画中文图表时不要再改 font.family。")
    return h


st = {"phase": "boot", "gw_proc": None, "sid": None, "home": None, "cfg_hash": None, "inputs_hash": None,
      "timings": {}, "turns": 0, "warm": None, "restored": None, "denied_mcp": [], "quarantined": [],
      "last_backup": None, "backup_dirty": False, "backup_sig": None, "secret_vars": []}
init_lock = threading.Lock()
turn_lock = threading.Lock()


def next_turn():
    """本 VM 的轮次计数(原子：并发轮次各拿各的号)"""
    with turn_lock:
        st["turns"] += 1
        return st["turns"]
backup_lock = threading.Lock()
warm_done = threading.Event()


def log(*a):
    print(f"[shim +{time.time() - T_BOOT:7.2f}s vm={VM_ID}]", *a, flush=True)


_creds = None


def creds():
    """进程内共享的 AWS 凭证(ci_files.SharedCredentials)：sid 作为分代键 → 快照前取的执行角色凭证在首个请求绑定会话后作废、
    重新取带 aws:AgentCoreRuntimeSourceSid 的会话凭证；取凭证在整台 VM 内串行并有限重试。加载失败退回每次新 Session"""
    global _creds
    if _creds is None:
        try:
            _creds = ci_files().shared_credentials(lambda: st["sid"])
        except Exception as e:
            log("shared credentials unavailable, fallback to per-call Session", repr(e)[:200]); _creds = False
    return _creds or None


def aws(svc, config=None):
    c = creds()
    if c:
        return ci_files().aws_client(svc, REGION, config, creds=c)     # 每次新客户端，凭证复用
    import boto3
    return boto3.Session(region_name=REGION).client(svc, config=config)


# ------------------------------------------------------------------ 配置生成
DISABLED_TOOLSETS = ["browser", "kanban", "cronjob", "web", "image_gen", "video_gen", "tts", "computer_use"]
DISABLED_PLUGINS = [
    "browser-browser-use", "browser-browserbase", "browser-firecrawl", "cua", "deepinfra", "fal", "krea",
    "meta-ai-image-gen", "openai", "openai-codex", "openrouter", "xai", "web-brave-free", "web-ddgs", "web-exa",
    "web-firecrawl", "web-keenable", "web-openai-native", "web-parallel", "web-perplexity", "web-searxng",
    "web-tavily", "web-xai", "kanban", "hermes-achievements", "hermes-mobile-app-connector"]


def _yaml_load(path):
    if not os.path.isfile(path):
        return None
    import yaml
    with open(path) as f:
        return yaml.safe_load(f) or {}


def _aws_env():
    """Hermes 给 stdio MCP 子进程的环境是按允许列表过滤过的(tools/mcp/config.py _build_safe_env)，
    AWS 凭证相关变量要显式放进每个 server 的 env，SigV4 代签进程才拿得到会话凭证"""
    return {k: v for k, v in os.environ.items() if k.startswith("AWS_") or k.startswith("ECS_")}


def sigv4_server(url, timeout=120):
    return {"command": PROXY, "args": [url, "--service", "bedrock-agentcore", "--region", REGION,
                                       "--log-level", "WARNING", "--timeout", str(timeout)],
            "env": _aws_env(), "timeout": timeout, "connect_timeout": 60}


def _org_yaml_via_s3(scope):
    """快照前 /mnt 还没挂载：用 S3 API 读同一份 mcp.yaml(执行角色对 org/ 的只读权限不依赖会话上下文键)"""
    import yaml
    key = "org/common/mcp.yaml" if scope == "common" else f"org/roles/{ROLE}/mcp.yaml"
    try:
        return yaml.safe_load(aws("s3").get_object(Bucket=BUCKET, Key=key)["Body"].read()) or {}
    except Exception as e:
        log("org mcp.yaml via s3 failed", key, repr(e)[:150]); return {}


def org_servers(via_s3=False):
    """企业 MCP 清单：/mnt/org-common/mcp.yaml + /mnt/org-role/mcp.yaml(S3 只读挂载，发布后新会话生效)
    servers.<名字>.type: gateway | agentcore-runtime (SigV4 代签) | http (直连，headers 可用 ${VAR})"""
    out, src = {}, {}
    for scope, base in (("common", ORG_COMMON), ("role", ORG_ROLE)):
        try:
            d = _org_yaml_via_s3(scope) if via_s3 else (_yaml_load(os.path.join(base, "mcp.yaml")) or {})
        except Exception as e:
            log("org mcp.yaml parse error", base, repr(e)[:200]); continue
        for name, s in (d.get("servers") or {}).items():
            if not isinstance(s, dict) or s.get("enabled") is False:
                continue
            key = name if name.startswith(ORG_PREFIX) else ORG_PREFIX + name
            t = s.get("type", "http")
            if t in ("gateway", "agentcore-runtime", "sigv4"):
                cfg = sigv4_server(s["url"], int(s.get("timeout", 120)))
            else:
                cfg = {"url": s["url"], **({"headers": s["headers"]} if s.get("headers") else {})}
            if s.get("tools"):
                cfg["tools"] = s["tools"]
            out[key] = cfg; src[key] = f"org/{scope}:{t}"
    return out, src


def _host_allowed(host):
    mode = POLICY.get("mode", "disabled")
    if mode == "allow_all":
        return True
    if mode == "allowlist":
        return any(host == d or host.endswith("." + d) for d in POLICY.get("domains", []))
    return False


def personal_servers(home):
    """个人 MCP：HERMES_HOME/ent/personal-mcp.yaml，按岗位外联策略过滤；返回 (允许的, 被拒的[(名字, 原因)])"""
    ok, denied = {}, []
    try:
        d = _yaml_load(os.path.join(home, "ent", "personal-mcp.yaml")) or {}
    except Exception as e:
        return ok, [("*", f"personal-mcp.yaml 解析失败: {e!r}"[:200])]
    mode = POLICY.get("mode", "disabled")
    for name, s in (d.get("servers") or {}).items():
        if not isinstance(s, dict):
            continue
        if name.startswith(ORG_PREFIX):
            denied.append((name, "个人 MCP 不能使用 org- 前缀")); continue
        if mode == "disabled":
            denied.append((name, f"岗位 {ROLE} 禁用个人 MCP")); continue
        if "url" in s:
            u = urllib.parse.urlparse(str(s["url"]))
            if u.scheme != "https":
                denied.append((name, "只允许 https")); continue
            if not _host_allowed(u.hostname or ""):
                denied.append((name, f"域名 {u.hostname} 不在岗位 {ROLE} 的允许列表 {POLICY.get('domains')}")); continue
            cfg = {"url": s["url"]}
            if s.get("headers"):
                cfg["headers"] = {str(k): str(v) for k, v in s["headers"].items()}
        elif "command" in s:
            # stdio 只允许镜像里预装的可执行文件：禁止 npx/uvx 现装(冷启动 + 供应链风险)
            if s["command"] not in STDIO_ALLOW:
                denied.append((name, f"stdio 命令 {s['command']} 不在预装允许列表 {STDIO_ALLOW}")); continue
            cfg = {"command": s["command"], "args": [str(a) for a in s.get("args", [])], "env": _aws_env()}
        else:
            denied.append((name, "缺少 url 或 command")); continue
        if s.get("tools"):
            cfg["tools"] = s["tools"]
        ok[name] = cfg
    return ok, denied


def local_tools_server(home):
    """企业本地工具(定时任务、个人 MCP 管理)：stdio MCP，身份(sid)由 shim 注入，不来自模型参数"""
    # sid 不放 env：本进程在快照前就已启动，sid 在首个请求时才知道 → shim 写 HERMES_HOME/ent/.sid，工具每次调用时读。
    # 即使 agent 改了这个文件，IAM 仍把 Scheduler/S3/Secrets 绑定到真实的 aws:AgentCoreRuntimeSourceSid，改了也只会失败
    env = dict(_aws_env(), ENT_HOME=home, ENT_ROLE=ROLE, ENT_BUCKET=BUCKET,
               ENT_PERSONAL_MCP_POLICY=json.dumps(POLICY), ENT_STDIO_ALLOW=":".join(STDIO_ALLOW), ENT_PLUGIN_SRC=PLUGIN_SRC)
    for k in ("ENT_RUNNER_ARN", "ENT_SCHEDULER_ROLE_ARN", "ENT_SCHED_GROUP", "ENT_SCHED_TZ", "ENT_SCHED_MAX"):
        env[k] = os.environ.get(k, "")
    return {"command": ENT_PY, "args": ["/opt/shim/ent_tools.py"], "env": env, "timeout": 60, "connect_timeout": 60}


def _tree_sig(d):
    """目录内容签名(相对路径 + 内容哈希)；不存在返回 None"""
    if not os.path.isdir(d):
        return None
    h = hashlib.sha256()
    for root, dirs, files in os.walk(d):
        dirs[:] = sorted(x for x in dirs if x not in ("__pycache__", "tests"))
        for f in sorted(files):
            if f.endswith((".pyc", ".pyo")):
                continue
            p = os.path.join(root, f)
            h.update(os.path.relpath(p, d).encode() + b"\0")
            with open(p, "rb") as fh:
                h.update(hashlib.sha256(fh.read()).digest())
    return h.hexdigest()


def ensure_plugin(home, name):
    """把镜像内插件 PLUGIN_SRC/<name> 放到 HERMES_HOME/plugins/<name>(Hermes 官方插件目录)。build_config 每次调用都校验：
    缺失或内容与镜像不一致(被改动)就整目录重新复制。返回是否改动过"""
    src, dst = os.path.join(PLUGIN_SRC, name), os.path.join(home, "plugins", name)
    want = _tree_sig(src)
    if want is None:
        raise FileNotFoundError(f"plugin {name} not found in {PLUGIN_SRC}")
    if _tree_sig(dst) == want:
        return False
    tmp = dst + f".tmp-{VM_ID}"
    shutil.rmtree(tmp, ignore_errors=True)
    shutil.copytree(src, tmp, ignore=shutil.ignore_patterns("__pycache__", "tests", "*.pyc"))
    shutil.rmtree(dst, ignore_errors=True)
    os.replace(tmp, dst)
    log("plugin installed", name, "->", dst)
    return True


def model_section():
    m = {"provider": MODEL_PROVIDER, "default": MODEL}
    if MODEL_BASE_URL:
        m["base_url"] = MODEL_BASE_URL
    if MODEL_PROVIDER == "custom":
        m["key_env"] = "MODEL_API_KEY"             # custom 端点的 key 放在模型密钥 JSON 的 MODEL_API_KEY 里
    ctx = MODEL_CONTEXT or ("1000000" if MODEL_PROVIDER == "bedrock" else "")
    if ctx:
        m["context_length"] = int(ctx)
    return m


_model_env = None


def model_env(reload=False):
    """模型 API key：从 Secrets Manager(ENT_MODEL_SECRET，企业级一份)读出 {"OPENROUTER_API_KEY": "..."} 之类，
    注入网关环境与 .env。快照前就要读到(预热对话要调模型)；每个用户绑定时重读一次(轮换 key 后新会话生效)"""
    global _model_env
    ids = [x for x in (ORG_SECRET, MODEL_SECRET) if x]     # 同名变量以模型密钥为准
    if not ids:
        return {}
    if _model_env is None or reload:
        new, ok = {}, True
        for sid_ in ids:
            try:
                d = json.loads(aws("secretsmanager").get_secret_value(SecretId=sid_)["SecretString"])
                new.update({k: str(v).replace("\n", "") for k, v in d.items() if re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", k)})
            except Exception as e:
                ok = False
                log("secret load failed", sid_, repr(e)[:200])
        if ok or _model_env is None:
            _model_env = new
            log("org/model secret loaded", sorted(new))
    return _model_env


def build_config(home, with_mcp=True, pre_snapshot=False):
    cfg = {
        "_config_version": 56,
        "model": model_section(),
        "approvals": {"mode": "off"},
        "terminal": {"backend": TERMINAL_BACKEND},
        "agent": {"disabled_toolsets": DISABLED_TOOLSETS, "environment_probe": False},
        "plugins": {"disabled": DISABLED_PLUGINS, "auto_update_check_hours": 0},
        "_default_plugins_installed": ["hermes-mobile-app-connector"],
        "kanban": {"dispatch_in_gateway": False, "notify_in_gateway": False},
        "skills": {"external_dirs": [os.path.join(ORG_COMMON, "skills"), os.path.join(ORG_ROLE, "skills")] + IMAGE_SKILLS},
    }
    if MODEL_PROVIDER == "bedrock":
        cfg["bedrock"] = {"region": REGION}
    if TERMINAL_BACKEND != "local":         # 插件提供的终端后端：启用插件 + 插件目录就位(Hermes 网关启动时按此加载)
        cfg["plugins"]["enabled"] = [TERMINAL_BACKEND]
        ensure_plugin(home, TERMINAL_BACKEND)
    src, denied = {}, []
    if with_mcp:
        servers = {"org-local": local_tools_server(home)}; src["org-local"] = "image:ent_tools.py"
        o, osrc = org_servers(via_s3=pre_snapshot); servers.update(o); src.update(osrc)
        p, denied = ({}, []) if pre_snapshot else personal_servers(home)
        for k, v in p.items():
            servers[k] = v; src[k] = "personal"
        cfg["mcp_servers"] = servers
    for ov_path in (CONFIG_OVERLAY, os.path.join(ORG_COMMON, "hermes-config.yaml"), os.path.join(ORG_ROLE, "hermes-config.yaml")):
        if pre_snapshot and (ov_path.startswith(ORG_COMMON) or ov_path.startswith(ORG_ROLE)):
            continue                                  # 快照前还没有挂载
        try:
            ov = _yaml_load(ov_path) if os.path.isfile(ov_path) else None
        except Exception as e:
            log("config overlay parse error", ov_path, repr(e)[:200]); ov = None
        if isinstance(ov, dict):
            _deep_merge(cfg, ov)
    return cfg, src, denied


def _deep_merge(dst, ov):
    """配置覆盖：字典递归合并，其余(列表/标量)整体替换"""
    for k, v in ov.items():
        if isinstance(v, dict) and isinstance(dst.get(k), dict):
            _deep_merge(dst[k], v)
        else:
            dst[k] = v
    return dst


def _hash(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def write_config(home, cfg):
    # JSON 是合法 YAML；写临时文件再 rename(会话存储支持 rename)，网关读到的永远是完整文件
    p = os.path.join(home, "config.yaml")
    tmp = p + ".tmp"
    with open(tmp, "w") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=1)
    os.replace(tmp, p)
    with open(p, "rb") as f:
        st["cfg_hash"] = hashlib.sha256(f.read()).hexdigest()


def write_env(home, extra):
    lines = ["API_SERVER_ENABLED=true", "API_SERVER_HOST=127.0.0.1", "API_SERVER_PORT=8642",
             f"API_SERVER_KEY={KEY}", "HERMES_YOLO_MODE=1"]
    for k, v in {**extra, **model_env()}.items():     # 模型 key 在后：个人密钥不能覆盖企业模型 key
        lines.append(f"{k}={v}")
    p = os.path.join(home, ".env")
    with open(p, "w") as f:
        f.write("\n".join(lines) + "\n")
    os.chmod(p, 0o600)


# ------------------------------------------------------------------ 个人凭证
def load_personal_secrets(sid):
    """Secrets Manager <ENT_SECRET_PREFIX>/<sid>/mcp：执行角色只允许读 ${aws:AgentCoreRuntimeSourceSid} 对应名字"""
    if not sid:
        return {}
    try:
        v = aws("secretsmanager").get_secret_value(SecretId=f"{SECRET_PREFIX}/{sid}/mcp")["SecretString"]
        d = json.loads(v)
        st["secret_vars"] = sorted(k for k in d if re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", k))
        return {k: str(d[k]).replace("\n", "") for k in st["secret_vars"]}
    except Exception as e:
        if "ResourceNotFound" not in repr(e):
            log("secret load failed", repr(e)[:200])
        st["secret_vars"] = []
        return {}


# ------------------------------------------------------------------ 个人 skill 冲突检查
def org_skill_names():
    names = set()
    for base in (ORG_COMMON, ORG_ROLE):
        d = os.path.join(base, "skills")
        if os.path.isdir(d):
            for root, dirs, files in os.walk(d):
                if "SKILL.md" in files:
                    names.add(os.path.basename(root))
    return names


def quarantine_conflicts(home):
    """个人 skill(HERMES_HOME/skills，优先级高于 external_dirs)若用了 org- 前缀或与企业 skill 重名，
    会遮蔽企业版本 → 挪到 skills-quarantine/ 并记录"""
    sk = os.path.join(home, "skills")
    if not os.path.isdir(sk):
        return
    org = org_skill_names()
    for root, dirs, files in os.walk(sk):
        if "SKILL.md" in files:
            n = os.path.basename(root)
            if n.startswith(ORG_PREFIX) or n in org:
                q = os.path.join(home, "skills-quarantine", f"{n}-{int(time.time())}")
                os.makedirs(os.path.dirname(q), exist_ok=True)
                shutil.move(root, q)
                st["quarantined"].append({"skill": n, "moved_to": q})
                log("quarantined personal skill", n)
            dirs[:] = []


# ------------------------------------------------------------------ 备份 / 恢复
def _backup_key(sid, name):
    return f"users/{sid}/backup/{name}"


PERSONAL_ITEMS = ("skills", "ent", "memories", "skills-quarantine", "SOUL.md")


def data_sig(home):
    """备份范围内数据的"指纹"(state.db/-wal 与个人目录下所有文件的 mtime+大小)。Hermes 在轮次之外也会写数据
    (如回复后的后台记忆整理写 memories/、state.db)，后台对账发现指纹变化就补一次备份，不依赖"轮次结束"这个时点"""
    if not home:
        return None
    sig = []
    for n in ("state.db", "state.db-wal"):
        try:
            x = os.stat(os.path.join(home, n)); sig.append((n, x.st_mtime_ns, x.st_size))
        except OSError:
            pass
    for sub in PERSONAL_ITEMS:
        base = os.path.join(home, sub)
        if os.path.isfile(base):
            x = os.stat(base); sig.append((sub, x.st_mtime_ns, x.st_size)); continue
        for root, _, files in os.walk(base):
            for f in files:
                try:
                    x = os.stat(os.path.join(root, f)); sig.append((os.path.join(root, f), x.st_mtime_ns, x.st_size))
                except OSError:
                    pass
    return hashlib.sha256(repr(sorted(sig)).encode()).hexdigest()


def personal_tar(home):
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as t:
        for sub in PERSONAL_ITEMS:
            p = os.path.join(home, sub)
            if os.path.exists(p):
                t.add(p, arcname=sub)
    return buf.getvalue()


def _snapshot(home):
    """state.db 在线一致性快照(sqlite backup API，不阻塞网关写) + 个人目录 tar；返回 (state.db.gz 字节|None, tar 字节)"""
    db = os.path.join(home, "state.db")
    body = None
    if os.path.exists(db):
        tmp = f"/tmp/state-backup-{VM_ID}.db"
        src = sqlite3.connect(db, timeout=30)
        dst = sqlite3.connect(tmp)
        src.backup(dst)
        dst.close(); src.close()
        with open(tmp, "rb") as f:
            body = gzip.compress(f.read())
        os.remove(tmp)
    return body, personal_tar(home)


def _ckpt_write(name, data):
    """写会话存储检查点：临时文件 + rename(会话存储支持 rename，读到的永远是完整文件)"""
    os.makedirs(CKPT, exist_ok=True)
    p = os.path.join(CKPT, name)
    with open(p + ".tmp", "wb") as f:
        f.write(data)
    os.replace(p + ".tmp", p)


def _err(stage, e):
    f = getattr(e, "filename", None)
    return f"{stage}: {e!r}"[:300] + (f" file={f}" if f else "")


def backup(reason="turn"):
    """两级备份：会话存储检查点(同 VM 本地 NFS，毫秒级；跨 stop/resume 保留) + S3 users/<sid>/backup/(持久，
    会话存储被重置时兜底)。都是整文件写，不依赖追加/原地改。两级互不影响：检查点写失败照样写 S3。
    reason=sigterm(停止会话)时不写检查点：实测平台在发 SIGTERM 之前就已摘掉会话存储(/mnt/home 退回镜像里 root 属主的
    空目录，hermes 用户建目录报 PermissionError)，写了也不会保留；S3 那份比检查点新，下次恢复按时间戳取 S3。"""
    sid, home = st["sid"], st["home"]
    if not (sid and home):
        return
    with backup_lock:
        t0 = time.time()
        errs = []
        sig = data_sig(home)               # 快照之前取：快照期间又有写入时，下一次对账会发现指纹不同再备份
        try:
            body, tar = _snapshot(home)
        except Exception as e:
            log("backup failed", _err("snapshot", e))
            st["last_backup"] = {"ts": time.time(), "reason": reason, "error": _err("snapshot", e)}
            return
        meta = json.dumps({"ts": time.time(), "reason": reason, "role": ROLE, "vm": VM_ID}).encode()
        t1 = time.time()
        ck = "skipped" if reason == "sigterm" else ("n/a" if not SESSION_HOME else "ok")
        if ck == "ok":
            try:
                if body is not None:
                    _ckpt_write("state.db.gz", body)
                _ckpt_write("home.tar.gz", tar); _ckpt_write("meta.json", meta)
            except Exception as e:
                ck = "error"; errs.append(_err("session_storage", e))
        t2 = time.time()
        s3_ok = not BUCKET
        if BUCKET:
            try:
                s3 = aws("s3")
                if body is not None:
                    s3.put_object(Bucket=BUCKET, Key=_backup_key(sid, "state.db.gz"), Body=body)
                s3.put_object(Bucket=BUCKET, Key=_backup_key(sid, "home.tar.gz"), Body=tar)
                s3.put_object(Bucket=BUCKET, Key=_backup_key(sid, "meta.json"), Body=meta)
                s3_ok = True
            except Exception as e:
                errs.append(_err("s3", e))
        st["last_backup"] = {"ts": time.time(), "reason": reason, "snapshot_s": round(t1 - t0, 3),
                             "session_storage": ck, "session_storage_s": round(t2 - t1, 3), "s3": s3_ok,
                             "s3_s": round(time.time() - t2, 3), "state_db_gz": len(body or b""), "home_tar": len(tar),
                             **({"error": "; ".join(errs)} if errs else {})}
        if errs:
            log("backup failed", reason, "; ".join(errs))
        if s3_ok:
            st["backup_dirty"] = False
            st["backup_sig"] = sig


def _apply(home, db_gz, tar):
    """网关(快照前已启动)正打开着 HERMES_HOME/state.db：用 SQLite 在线备份 API 把用户的库整体灌进去
    (目标库被其他连接打开时也安全，网关后续读到的就是用户的历史)，不替换文件、不重启网关"""
    got = []
    if db_gz:
        tmp = f"/tmp/restore-{VM_ID}.db"
        with open(tmp, "wb") as f:
            f.write(gzip.decompress(db_gz))
        src = sqlite3.connect(tmp)
        dst = sqlite3.connect(os.path.join(home, "state.db"), timeout=60)
        # Hermes 用"代际戳"(PRAGMA application_id + state_meta.db_file_generation)识别 state.db 是否被换掉，
        # backup 会把用户库的戳一起拷过来 → 网关报 StoreReplaced 拒绝写入。先把在线库的戳写进待灌入的库再 backup
        live_app = dst.execute("PRAGMA application_id").fetchone()[0]
        live_gen = dst.execute("SELECT value FROM state_meta WHERE key='db_file_generation'").fetchone()
        src.execute(f"PRAGMA application_id={int(live_app)}")
        if live_gen:
            src.execute("INSERT OR REPLACE INTO state_meta(key,value) VALUES('db_file_generation',?)", (live_gen[0],))
        src.commit()
        src.backup(dst)
        dst.close(); src.close(); os.remove(tmp)
        got.append("state.db")
    if tar:
        with tarfile.open(fileobj=io.BytesIO(tar), mode="r:gz") as t:
            t.extractall(home, filter="data")
        got.append("home.tar.gz")
    return got


def restore_if_needed(sid, home):
    """新 VM 的 HERMES_HOME 只有快照前的预热数据 → 优先用会话存储检查点(更快)；没有(首次/发版重置/14 天过期)或 S3 更新 → 用 S3"""
    t0 = time.time()
    rd = lambda n: open(os.path.join(CKPT, n), "rb").read() if os.path.isfile(os.path.join(CKPT, n)) else None
    ck_meta = json.loads(rd("meta.json") or b"{}") if SESSION_HOME else {}
    s3_meta = {}
    s3 = aws("s3") if BUCKET else None
    if s3:
        try:
            s3_meta = json.loads(s3.get_object(Bucket=BUCKET, Key=_backup_key(sid, "meta.json"))["Body"].read())
        except Exception as e:
            if "NoSuchKey" not in repr(e):
                log("restore meta failed", repr(e)[:200])
    src, got = "none", []
    if ck_meta and ck_meta.get("ts", 0) >= s3_meta.get("ts", 0):
        src, got = "session_storage", _apply(home, rd("state.db.gz"), rd("home.tar.gz"))
    elif s3_meta:
        def g(n):
            try:
                return s3.get_object(Bucket=BUCKET, Key=_backup_key(sid, n))["Body"].read()
            except Exception:
                return None
        src, got = "s3", _apply(home, g("state.db.gz"), g("home.tar.gz"))
    r = {"source": src, "restored": got, "s": round(time.time() - t0, 3),
         "ckpt_ts": ck_meta.get("ts"), "s3_ts": s3_meta.get("ts")}
    log("restore", r)
    return r


# ------------------------------------------------------------------ 网关进程
def spawn_gateway(home, extra_env=None):
    env = dict(os.environ, HERMES_HOME=home, HOME=os.environ.get("HOME", "/opt/data"),
               API_SERVER_ENABLED="true", API_SERVER_HOST="127.0.0.1", API_SERVER_PORT="8642",
               API_SERVER_KEY=KEY, HERMES_YOLO_MODE="1",
               # 不把镜像自带的 100+ 个通用 skill 同步进个人目录(个人目录只放用户自己的 skill，备份才小)
               HERMES_BUNDLED_SKILLS="/opt/ent/empty-skills",
               HERMES_WRITE_SAFE_ROOT=f"{home}:/tmp",
               # agentcore_ci 插件：凭证分代文件(会话绑定后 .sid 内容变化 → 插件重新取会话凭证)、每个对话预建的沙箱目录
               HERMES_CI_CRED_EPOCH_FILE=os.path.join(home, "ent", ".sid"),
               HERMES_CI_TASK_DIRS=os.path.join(OUTBOX, "{conversation}"))
    env.update(extra_env or {})
    env.update(model_env())
    p = subprocess.Popen(["hermes", "gateway", "run", "--no-supervise"], env=env, cwd=home)
    t0 = time.time()
    while True:
        if p.poll() is not None:
            tail = ""
            try:
                tail = open(os.path.join(home, "logs", "errors.log")).read()[-1500:]
            except Exception:
                pass
            raise RuntimeError(f"gateway exited rc={p.returncode} errors.log tail: {tail}")
        try:
            with urllib.request.urlopen(GW + "/health", timeout=1) as r:
                if r.status == 200:
                    return p, time.time() - t0
        except Exception:
            pass
        if time.time() - t0 > 300:
            raise TimeoutError("gateway not healthy in 300s")
        time.sleep(0.1)


def stop_gateway(p):
    if p and p.poll() is None:
        p.terminate()
        try:
            p.wait(30)
        except Exception:
            p.kill(); p.wait()


def gw(method, path, body=None, sid_header=None, timeout=1800):
    h = {"Authorization": "Bearer " + KEY, "Content-Type": "application/json"}
    if sid_header:
        h["X-Hermes-Session-Id"] = sid_header[:200]
    req = urllib.request.Request(GW + path, method=method, headers=h,
                                 data=json.dumps(body).encode() if body is not None else None)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read() or b"{}")


def _messages(content, system=None):
    return ([{"role": "system", "content": system}] if system else []) + [{"role": "user", "content": content}]


def chat(conv, msg, system=None):
    d = gw("POST", "/v1/chat/completions", {"model": "hermes-agent", "stream": False,
                                            "messages": _messages(msg, system)}, sid_header=conv)
    c = d["choices"][0]
    return c["message"].get("content") or "", c.get("finish_reason"), d.get("usage", {})


def chat_stream(conv, content, system=None):
    """Hermes chat completions stream:true → 逐个产出 (类型, 数据)：("delta", 文本) / ("tool", {...}) / ("finish", {...})。
    SSE 帧：无 event 的 data 是 OpenAI chunk；event: hermes.tool.progress 是工具开始/结束(Hermes 公开的扩展帧)"""
    h = {"Authorization": "Bearer " + KEY, "Content-Type": "application/json", "Accept": "text/event-stream",
         "X-Hermes-Session-Id": conv[:200]}
    req = urllib.request.Request(GW + "/v1/chat/completions", method="POST", headers=h, data=json.dumps(
        {"model": "hermes-agent", "stream": True, "messages": _messages(content, system)}).encode())
    with urllib.request.urlopen(req, timeout=1800) as r:
        yield "open", None                              # Hermes 回了响应头(分段计时用)
        ev, data = None, []
        while True:
            line = r.readline()
            if not line:
                break
            line = line.decode("utf-8", "replace").rstrip("\r\n")
            if line.startswith("event:"):
                ev = line[6:].strip(); continue
            if line.startswith("data:"):
                data.append(line[5:].lstrip()); continue
            if line == "" and data:                     # 帧结束
                raw = "\n".join(data); data = []
                e, ev = ev, None
                if raw == "[DONE]":
                    break
                try:
                    d = json.loads(raw)
                except Exception:
                    continue
                if e == "hermes.tool.progress":
                    yield "tool", {k: d.get(k) for k in ("tool", "label", "status", "toolCallId")}
                elif e is None and d.get("choices"):
                    c = d["choices"][0]
                    txt = (c.get("delta") or {}).get("content")
                    if txt:
                        yield "delta", txt
                    if c.get("finish_reason"):
                        yield "finish", {"finish": c["finish_reason"], "usage": d.get("usage") or {}}
                elif e is None and d.get("error"):
                    yield "finish", {"finish": "error", "error": str(d.get("error"))[:300]}


# ------------------------------------------------------------------ 附件 / 生成文件
_NAME_RE = re.compile(r"[^\w.\-()\u4e00-\u9fff]+")


def safe_name(n):
    n = _NAME_RE.sub("_", os.path.basename(str(n or "")))[:120].strip("._") or "file"
    return n


def prepare_attachments(sid, atts):
    """attachments=[{"key": "users/<sid>/inbox/<id>/<名字>"}]：只接受本会话 sid 前缀(IAM 也只放行本前缀)，
    拉到 INBOX/<id>/<名字>；返回 (说明文本, 图片 image_url 部件, 元数据)"""
    lines, imgs, meta = [], [], []
    for a in (atts or [])[:10]:
        key = str((a or {}).get("key", ""))
        parts = key.split("/")
        if len(parts) != 5 or parts[0] != "users" or parts[1] != sid or parts[2] != "inbox" \
                or not re.fullmatch(r"[0-9a-f]{32}", parts[3]) or safe_name(parts[4]) != parts[4]:
            meta.append({"key": key[:200], "error": "rejected: not in own inbox"}); continue
        dst = os.path.join(INBOX, parts[3], parts[4])
        try:
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            if not os.path.isfile(dst):
                o = aws("s3").get_object(Bucket=BUCKET, Key=key)
                if o["ContentLength"] > MAX_ATT_BYTES:
                    raise ValueError("too large")
                with open(dst + ".part", "wb") as f:
                    shutil.copyfileobj(o["Body"], f)
                os.replace(dst + ".part", dst)
            size = os.path.getsize(dst)
            ext = os.path.splitext(dst)[1].lower()
            lines.append(f"- {dst} ({size} 字节)")
            if ext in IMG_EXT and size <= 5 * 1024 * 1024:
                import base64
                imgs.append({"type": "image_url", "image_url": {
                    "url": f"data:{IMG_EXT[ext]};base64," + base64.b64encode(open(dst, "rb").read()).decode()}})
            meta.append({"name": parts[4], "path": dst, "size": size})
        except Exception as e:
            log("attachment failed", key[:120], repr(e)[:200])
            meta.append({"key": key[:200], "error": repr(e)[:200]})
    text = ("[附件] 用户本轮上传了以下文件(已下载到本地，可直接读取)：\n" + "\n".join(lines)) if lines else ""
    return text, imgs, meta


def outbox_scan(d, recursive=True):
    """{相对路径: (mtime_ns, 大小)}；recursive=False 只看 d 下直接的文件(outbox 根目录兜底用)"""
    out = {}
    if not os.path.isdir(d):
        return out
    for root, dirs, files in os.walk(d):
        for f in files:
            p = os.path.join(root, f)
            try:
                s_ = os.stat(p)
                out[os.path.relpath(p, d)] = (s_.st_mtime_ns, s_.st_size)
            except FileNotFoundError:
                pass
        if not recursive:
            break
    return out


# 进行中的对话轮次：outbox 根目录兜底归属用(模型没按约定写进本对话目录、直接写在 outbox 根下时)
_turns_lock = threading.Lock()
_turns = {}


def turn_begin(conv):
    """记录本轮开始；返回 (令牌, 本轮开始时 outbox 快照)。overlap=本轮生命周期内是否有别的轮次同时在跑"""
    d = conv_outbox(conv)
    os.makedirs(d, exist_ok=True)
    tok = secrets.token_hex(6)
    with _turns_lock:
        for v in _turns.values():
            v["overlap"] = True
        _turns[tok] = {"conv": conv, "overlap": bool(_turns)}
    return tok, {"conv": outbox_scan(d), "root": outbox_scan(OUTBOX, recursive=False)}


def turn_end(tok, conv, before):
    """本轮结束(取回之后、发布之前)：按本轮期间有没有并发轮次决定是否认领 outbox 根目录的新文件，然后注销本轮。
    返回 {"overlap", "claimed", "unclaimed"}"""
    with _turns_lock:
        overlap = (_turns.get(tok) or {"overlap": True})["overlap"]
    try:
        claimed, unclaimed = claim_root_files(conv, before.get("root") or {}, overlap)
    finally:
        with _turns_lock:
            _turns.pop(tok, None)
    return {"overlap": overlap, "claimed": claimed, "unclaimed": unclaimed}


def claim_root_files(conv, before_root, overlap):
    """outbox 根目录下本轮新增/变化的文件(老习惯/模型没照约定写)：只有本轮期间没有别的轮次同时在跑，才能确定是本对话的，
    挪进本对话目录；有并发时不认领(宁可不附，也不串到别的对话)，返回未认领的文件名写进元数据。
    Code Interpreter 后端：沙箱按对话一个，沙箱 outbox 根下的文件在取回时就已落到本对话目录，这里一般为空"""
    new = [r for r, sig in outbox_scan(OUTBOX, recursive=False).items()
           if before_root.get(r) != sig and not r.endswith((".part", ".tmp")) and not r.startswith(".")]
    if not new:
        return [], []
    if overlap:
        log("outbox root files not claimed (concurrent turns)", conv, new[:10])
        return [], new
    d, moved = conv_outbox(conv), []
    for r in new:
        try:
            os.replace(os.path.join(OUTBOX, r), os.path.join(d, r)); moved.append(r)
        except OSError as e:
            log("outbox root claim failed", r, repr(e)[:150])
    return moved, []


_ci_mod = None
_ci_mod_lock = threading.Lock()
_ci_known = {}          # CI 会话 ID → {相对路径: (大小, mtime)}：已取回过的不再重复落盘(否则每轮都会被当成新文件)
_ci_seen = {}           # CI 会话 ID → 上次取回时插件脏标记 exec_seq：之后没再执行过命令的会话不取


class Seg:
    """分段计时：各点相对 t0(收到请求)的秒数"""
    def __init__(self, t0):
        self.t0, self.d = t0, {}

    def mark(self, k):
        self.d[k] = round(time.time() - self.t0, 3)


def bg_state():
    """请求到达时后台在忙什么(排查 CPU 争用)"""
    try:
        la = round(os.getloadavg()[0], 2)
    except OSError:
        la = None
    return {"backup_running": backup_lock.locked(), "reconciling": st.get("reconciling", False), "load1": la,
            "cpus": os.cpu_count()}


def ci_files():
    """插件里只依赖 boto3 的传输层(与插件同一份代码)，按文件路径加载，不 import Hermes"""
    global _ci_mod
    if _ci_mod is not None:
        return _ci_mod
    with _ci_mod_lock:
        if _ci_mod is not None:
            return _ci_mod
        import importlib.util
        spec = importlib.util.spec_from_file_location("agentcore_ci_files", os.path.join(PLUGIN_SRC, "agentcore_ci", "ci_files.py"))
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        m.shared_credentials(lambda: st["sid"])     # 本进程的共享凭证以 sid 分代(CI 调用的重试也作废这一份)
        _ci_mod = m
    return _ci_mod


def prefetch_ci_files():
    """快照恢复后的新 VM 里文件是首次读时才懒加载的：网关首次建 Code Interpreter 会话要读 botocore 的服务模型/endpoints，
    实测偶发数秒。用户首个请求时在后台先读一遍(页缓存进程间共享)，与模型首轮推理并行，缩短对话里首次执行代码的等待"""
    import glob
    t0, n = time.time(), 0
    sp = ["/opt/hermes/.venv/lib/python*/site-packages", "/opt/ent/venv/lib/python*/site-packages"]  # 网关与 shim 两份 boto3
    pats = [f"{v}/{x}" for v in sp for x in ("botocore/data/bedrock-agentcore/*/*", "botocore/data/*.json",
                                             "botocore/data/sts/*/*", "boto3/data/*/*/*")] + [
            os.path.join(PLUGIN_SRC, TERMINAL_BACKEND, "*"), os.path.join(HOME_DIR, "plugins", TERMINAL_BACKEND, "*"),
            os.environ.get("HERMES_CI_HOME_OVERLAY", "/opt/ent/ci-home") + "/**/*"]
    for pat in pats:
        for p in glob.glob(pat, recursive=True):
            try:
                if os.path.isfile(p):
                    with open(p, "rb") as f:
                        while f.read(1 << 20):
                            pass
                    n += 1
            except OSError:
                pass
    st["timings"]["ci_prefetch"] = {"files": n, "s": round(time.time() - t0, 3)}


def outbox_pull_ci(conv):
    """代码在 Code Interpreter 里执行时，生成文件写在沙箱的 outbox：本轮结束先取回本地 OUTBOX，再由 outbox_publish 上传。
    只取本对话(conv)的 CI 会话，且只在插件脏标记显示"上次取回后又执行过命令"时才取：普通对话(没调 terminal /
    execute_code / 文件工具 / process)读一下本地状态文件就返回，不发任何 CI 请求。
    返回 (取回的文件列表, 用时秒, 统计)；失败只记日志，不影响本轮回复"""
    if TERMINAL_BACKEND != "agentcore_ci" or not st["home"]:
        return [], 0.0, {"reason": "backend_local"}
    t0 = time.time()
    pre = conv + "/"

    def rel_map(r):                     # 沙箱按对话一个：沙箱 outbox 下全部文件都属于本对话 → 落到本地 outbox/<对话ID>/
        return r[len(pre):] if r.startswith(pre) else r
    try:
        m = ci_files()
        states, info = m.select_states(st["home"], conv, _ci_seen)
        info["reason"] = "dirty" if states else ("no_ci_session" if not info["sessions_conv"] else "clean")
        got = m.pull_outbox(st["home"], OUTBOX, known=_ci_known, max_bytes=MAX_OUT_BYTES, seen=_ci_seen,
                            states=states, local_dir=conv_outbox(conv), rel_map=rel_map) if states else []
    except Exception as e:
        log("ci outbox pull failed", repr(e)[:300]); got, info = [{"error": repr(e)[:300]}], {"reason": "error"}
    for g in got:
        if g.get("error"):
            log("ci outbox pull", g)
    return got, round(time.time() - t0, 3), info


def outbox_publish(sid, conv, before):
    """只看本对话目录 outbox/<对话ID>/：本轮新增/变化的文件 → s3 users/<sid>/outbox/<对话ID>/<名字>；
    返回文件列表(给 BFF/IM 生成下载链接)。before = turn_begin 时本对话目录的快照"""
    files = []
    if not (BUCKET and sid):
        return files
    d = conv_outbox(conv)
    for rel, sig in sorted(outbox_scan(d).items()):
        if before.get(rel) == sig or rel.endswith((".part", ".tmp")) or os.path.basename(rel).startswith("."):
            continue
        name = safe_name(rel.replace(os.sep, "_"))
        if sig[1] > MAX_OUT_BYTES:
            files.append({"name": name, "error": "too large"}); continue
        key = f"users/{sid}/outbox/{conv}/{name}"
        try:
            aws("s3").upload_file(os.path.join(d, rel), BUCKET, key)
            files.append({"name": name, "key": key, "size": sig[1]})
        except Exception as e:
            log("outbox upload failed", key, repr(e)[:200])
            files.append({"name": name, "error": repr(e)[:200]})
    return files[:20]


def build_turn(sid, body, conv):
    """组装本轮发给 Hermes 的 user content(+附件)与 system 提示(含本对话的交付目录)"""
    msg = body.get("message") or ""
    if body.get("action") == "cron_run":
        msg = f"[定时任务 {body.get('task_id', '')} 自动触发] {msg}"
    att_text, imgs, att_meta = prepare_attachments(sid, body.get("attachments"))
    text = msg + ("\n\n" + att_text if att_text else "")
    content = [{"type": "text", "text": text}] + imgs if imgs else text
    return content, file_hint(conv), att_meta


def prewarm():
    """快照前：在本地 HERMES_HOME 起网关并保持运行(进程随快照保存 → 首个请求不用再冷启动 Python/网关，实测见文档)。
    企业 MCP(从 S3 API 读 org mcp.yaml)与本地工具也在此时连好；跑一轮对话把模型调用路径热身，然后删掉预热会话。"""
    t0 = time.time()
    home = HOME_DIR
    try:
        import boto3   # 预先加载服务模型(页缓存/模块进快照)；这里建的客户端不保留
        for svc in ("s3", "secretsmanager", "scheduler"):
            boto3.Session(region_name=REGION).client(svc)
        os.makedirs(os.path.join(home, "ent"), exist_ok=True)
        cfg, src, _ = build_config(home, pre_snapshot=True)
        st["mcp_src"] = src
        write_config(home, cfg); write_env(home, {})
        st["inputs_hash"] = None
        p, ready = spawn_gateway(home)
        st["gw_proc"] = p
        conv = "prewarm-" + secrets.token_hex(6)
        if os.environ.get("ENT_PREWARM_CHAT", "1") == "1":
            try:
                chat(conv, "只回复 OK")
                gw("DELETE", f"/api/sessions/{conv}", timeout=30)
            except Exception as e:
                log("prewarm chat failed", repr(e)[:200])
        st["warm"] = {"gw_ready_s": round(ready, 2), "total_s": round(time.time() - t0, 2)}
    except Exception as e:
        st["warm"] = {"error": repr(e)[:300]}
    log("prewarm", st["warm"])
    warm_done.set()


def ensure_user(sid):
    """首个请求：挂载与会话凭证已就绪 → 把用户数据灌进常驻网关的 HERMES_HOME → 合并配置(skill 外部目录、个人 MCP、凭证)。
    网关不重启：external_dirs 按 config.yaml 签名缓存，重写即刷新；MCP 增删由网关每分钟对账；.env 每轮重读。"""
    if st["phase"] == "ready":
        if sid and st["sid"] and sid != st["sid"]:
            raise PermissionError("该 VM 已绑定其他会话")      # 防御：一个 VM 只服务一个 runtimeSessionId
        return
    with init_lock:
        if st["phase"] == "ready":
            return
        warm_done.wait(600)
        T = {}
        t0 = time.time()
        home = HOME_DIR
        os.makedirs(os.path.join(home, "ent"), exist_ok=True)
        os.makedirs(INBOX, exist_ok=True); os.makedirs(OUTBOX, exist_ok=True)
        st["sid"], st["home"] = sid, home
        with open(os.path.join(home, "ent", ".sid"), "w") as f:
            f.write(sid or "")
        if st["gw_proc"] is None:                       # k8s 模式 / 预热失败：现在才起网关
            cfg, src, denied = build_config(home)
            write_config(home, cfg); write_env(home, {})
            st["gw_proc"], T["gateway_ready_s"] = spawn_gateway(home)
        st["restored"] = restore_if_needed(sid, home) if SESSION_HOME else None
        T["restore_s"] = round(time.time() - t0, 3)
        t1 = time.time()
        secrets_env = load_personal_secrets(sid) if SESSION_HOME else {}
        model_env(reload=True)
        T["secrets_s"] = round(time.time() - t1, 3)
        quarantine_conflicts(home)
        cfg, src, denied = build_config(home)
        st["mcp_src"], st["denied_mcp"] = src, denied
        write_config(home, cfg); write_env(home, secrets_env)
        st["inputs_hash"] = _hash([cfg, secrets_env])
        T["ensure_total_s"] = round(time.time() - t0, 3)
        T["since_boot_s"] = round(time.time() - T_BOOT, 3)
        st["timings"] = T
        if TERMINAL_BACKEND == "agentcore_ci":
            threading.Thread(target=prefetch_ci_files, daemon=True).start()
        st["phase"] = "ready"
        st["backup_sig"] = data_sig(home)          # 刚恢复的数据就是备份里的内容：作为"未变化"的基准
        log("user ready", sid, T)
        threading.Thread(target=reconcile_loop, daemon=True).start()


def reconcile_once():
    """热发布 + 防篡改：org 配置/个人 MCP/个人凭证变化 → 重写 config.yaml(网关约 60 s 内对账增删 MCP)；
    config.yaml 被 agent 改动 → 改回 shim 生成的版本"""
    st["reconciling"] = True
    try:
        return _reconcile_once()
    finally:
        st["reconciling"] = False


def _reconcile_once():
    home = st["home"]
    quarantine_conflicts(home)
    cfg, src, denied = build_config(home)
    secrets_env = load_personal_secrets(st["sid"]) if SESSION_HOME else {}
    h = _hash([cfg, secrets_env])
    p = os.path.join(home, "config.yaml")
    try:
        with open(p, "rb") as f:
            cur = hashlib.sha256(f.read()).hexdigest()
    except FileNotFoundError:
        cur = None
    if h != st["inputs_hash"] or cur != st["cfg_hash"]:
        why = "inputs changed" if h != st["inputs_hash"] else "config.yaml tampered"
        write_config(home, cfg); write_env(home, secrets_env)
        st["inputs_hash"], st["mcp_src"], st["denied_mcp"] = h, src, denied
        log("config rewritten:", why)
        return why
    return None


def reconcile_loop():
    while True:
        time.sleep(20)
        try:
            reconcile_once()
            if st["backup_dirty"]:
                backup("periodic")
            elif st["sid"] and st.get("backup_sig") and data_sig(st["home"]) != st["backup_sig"]:
                backup("changed")          # 轮次之外的写入(后台记忆整理等)
        except Exception as e:
            log("reconcile error", repr(e)[:200])


# ------------------------------------------------------------------ 动作
def list_skills():
    def scan(d):
        out = []
        if os.path.isdir(d):
            for root, dirs, files in os.walk(d):
                if "SKILL.md" in files:
                    desc = ""
                    try:
                        m = re.search(r"^description:\s*(.+)$", open(os.path.join(root, "SKILL.md")).read(4000), re.M)
                        desc = m.group(1).strip().strip('"') if m else ""
                    except Exception:
                        pass
                    out.append({"name": os.path.basename(root), "description": desc[:120]})
                    dirs[:] = []
        return sorted(out, key=lambda x: x["name"])
    home = st["home"]
    return {"org_common": scan(os.path.join(ORG_COMMON, "skills")), "org_role": scan(os.path.join(ORG_ROLE, "skills")),
            "personal": scan(os.path.join(home, "skills"))}


def _ci_sessions_brief():
    try:
        return [{k: s.get(k) for k in ("task_id", "session_id", "started", "exec_seq", "last_exec")} | {"metrics": s.get("metrics")}
                for s in ci_files().sessions_state(st["home"])]
    except Exception as e:
        return [{"error": repr(e)[:200]}]


def inventory():
    try:
        tools = gw("GET", "/v1/toolsets", timeout=30)
    except Exception as e:
        tools = {"error": repr(e)[:200]}
    servers = {k: {"source": v, **({"url": "(sigv4 proxy)"} if "proxy" in str(v) else {})} for k, v in (st.get("mcp_src") or {}).items()}
    return {"role": ROLE, "sid": st["sid"], "terminal_backend": TERMINAL_BACKEND,
            "ci": {"identifier": os.environ.get("HERMES_CI_IDENTIFIER"), "sessions": _ci_sessions_brief()}
            if TERMINAL_BACKEND == "agentcore_ci" else None,
            "skills": list_skills(), "mcp_servers": servers,
            "mcp_denied": [{"name": n, "reason": r} for n, r in st["denied_mcp"]],
            "personal_mcp_policy": POLICY, "secret_vars": st["secret_vars"], "org_secret_vars": sorted(model_env()), "quarantined": st["quarantined"],
            "toolsets": tools, "timings": st["timings"], "warm": st["warm"], "restored": st["restored"],
            "last_backup": st["last_backup"], "vm": VM_ID,
            "credentials": (creds().stats if creds() else None)}


def handle(body, sid, t_recv=None):
    action = body.get("action", "chat")
    t_in = time.time()
    seg = Seg(t_recv or t_in); seg.mark("body_read")
    bg = bg_state()
    fresh = st["phase"] != "ready"
    ensure_user(sid)
    t_ready = time.time()
    seg.mark("ensure")
    meta = {"vm": VM_ID, "cold": fresh, "ensure_s": round(t_ready - t_in, 3), "role": ROLE}
    if fresh:
        meta["timings"] = st["timings"]; meta["restored"] = st["restored"]; meta["warm"] = st["warm"]
    if action == "chat" or action == "cron_run":
        conv = body.get("conversation_id") or ("c-" + time.strftime("%Y%m%d-%H%M%S") + "-" + secrets.token_hex(3))
        if not conv_ok(conv):
            return 400, {"error": "bad conversation_id"}
        content, system, att_meta = build_turn(sid, body, conv)
        seg.mark("build_turn")
        tok, before = turn_begin(conv)
        seg.mark("outbox_scan")
        try:
            try:
                txt, fin, usage = chat(conv, content, system); err = None
            except urllib.error.HTTPError as e:
                txt, fin, usage, err = "", "error", {}, f"HTTP {e.code} {e.read()[:300]!r}"
            except Exception as e:
                txt, fin, usage, err = "", "error", {}, repr(e)[:300]
            turn_no = next_turn()
            st["backup_dirty"] = True
            seg.mark("hermes_end")
            threading.Thread(target=backup, args=(action,), daemon=True).start()
            pulled, meta["ci_pull_s"], pinfo = outbox_pull_ci(conv)
            seg.mark("pull")
        finally:
            ob = turn_end(tok, conv, before)
        files = outbox_publish(sid, conv, before["conv"])
        seg.mark("publish")
        meta.update(agent_s=round(time.time() - t_ready, 3), finish=fin, usage=usage, turn=turn_no,
                    terminal_backend=TERMINAL_BACKEND, ci_pulled=len([p for p in pulled if p.get("local")]),
                    ci_pull_reason=pinfo.get("reason"), ci_pull_sessions=pinfo, seg=seg.d, bg=bg, outbox=ob,
                    total_s=round(time.time() - (t_recv or t_in), 3))
        return 200, {"conversation_id": conv, "response": txt, "error": err, "files": files,
                     "attachments": att_meta, "meta": meta}
    if action == "list_sessions":
        d = gw("GET", "/api/sessions?limit=100", timeout=30)
        rows = [{k: s.get(k) for k in ("id", "title", "started_at", "last_active", "preview", "message_count")}
                for s in d.get("data", []) if not str(s.get("id", "")).startswith("prewarm-")]
        return 200, {"sessions": rows, "meta": meta}
    if action == "messages":
        conv = body.get("conversation_id", "")
        d = gw("GET", f"/api/sessions/{urllib.parse.quote(conv, safe='')}/messages?limit=200&order=oldest", timeout=30)
        msgs = [{"role": m.get("role"), "content": m.get("content"), "tool_name": m.get("tool_name"),
                 "timestamp": m.get("timestamp")} for m in d.get("data", [])]
        return 200, {"conversation_id": conv, "messages": msgs, "meta": meta}
    if action == "inventory":
        return 200, {**inventory(), "meta": meta}
    if action == "reconcile":
        return 200, {"result": reconcile_once(), "meta": meta}
    if action == "backup":
        backup("manual"); return 200, {"last_backup": st["last_backup"], "meta": meta}
    if action == "stats":
        return 200, {**stats_action(body), "meta": meta}
    if action == "delete_sessions":
        return 200, {**delete_sessions(body.get("ids") or []), "meta": meta}
    return 400, {"error": f"unknown action {action}"}


# ------------------------------------------------------------------ 运维：资源采样(只读) / 删除历史对话
# 只经 /invocations(IAM + 会话绑定)调用；BFF 不路由这两个动作，网页/IM 客户端到不了
_stats = {"samples": [], "thread": None, "stop": threading.Event(), "until": 0}


def _read(p):
    try:
        with open(p) as f:
            return f.read()
    except OSError:
        return ""


def _proc_tree(root_pid):
    """root_pid 及全部子孙进程：(进程数, 线程数, RSS 字节合计)"""
    kids = {}
    for d in os.listdir("/proc"):
        if d.isdigit():
            s = _read(f"/proc/{d}/stat")
            if s:
                kids.setdefault(int(s.rsplit(")", 1)[1].split()[1]), []).append(int(d))
    todo, n, thr, rss = [root_pid], 0, 0, 0
    while todo:
        p = todo.pop()
        sv = _read(f"/proc/{p}/status")
        if not sv:
            continue
        n += 1
        for line in sv.splitlines():
            if line.startswith("VmRSS:"):
                rss += int(line.split()[1]) * 1024
            elif line.startswith("Threads:"):
                thr += int(line.split()[1])
        todo += kids.get(p, [])
    return n, thr, rss


def stats_sample():
    cpu = [int(x) for x in _read("/proc/stat").splitlines()[0].split()[1:]]
    mi = {l.split(":")[0]: int(l.split()[1]) * 1024 for l in _read("/proc/meminfo").splitlines() if l.split()[1:]}
    p = st.get("gw_proc")
    gw_n, gw_thr, gw_rss = _proc_tree(p.pid) if p and p.poll() is None else (0, 0, 0)
    cg = _read("/sys/fs/cgroup/memory.current").strip()
    return {"t": round(time.time(), 3), "cpu_total": sum(cpu), "cpu_idle": cpu[3] + (cpu[4] if len(cpu) > 4 else 0),
            "mem_total": mi.get("MemTotal"), "mem_avail": mi.get("MemAvailable"), "cgroup_mem": int(cg) if cg.isdigit() else None,
            "gw_procs": gw_n, "gw_threads": gw_thr, "gw_rss": gw_rss, "procs": sum(1 for d in os.listdir("/proc") if d.isdigit()),
            "load1": round(os.getloadavg()[0], 2)}


def _stats_loop(interval):
    while not _stats["stop"].is_set() and time.time() < _stats["until"]:
        try:
            _stats["samples"].append(stats_sample())
            del _stats["samples"][:-3000]
        except Exception as e:
            log("stats sample failed", repr(e)[:200])
        _stats["stop"].wait(interval)


def stats_action(body):
    """op=start(interval 默认 0.5 s，最长 max_s 默认 900 s 自动停) | read(since=时间戳) | stop | now"""
    op = body.get("op", "now")
    if op == "start":
        _stats["stop"].set()
        if _stats["thread"]:
            _stats["thread"].join(5)
        _stats["samples"], _stats["stop"] = [], threading.Event()
        _stats["until"] = time.time() + min(float(body.get("max_s", 900)), 1800)
        _stats["thread"] = threading.Thread(target=_stats_loop, args=(max(float(body.get("interval", 0.5)), 0.2),), daemon=True)
        _stats["thread"].start()
        return {"started": True, "cpus": os.cpu_count()}
    if op == "stop":
        _stats["stop"].set()
    if op in ("read", "stop"):
        since = float(body.get("since", 0))
        return {"samples": [s for s in _stats["samples"] if s["t"] > since], "cpus": os.cpu_count()}
    return {"sample": stats_sample(), "cpus": os.cpu_count()}


def delete_sessions(ids):
    """用 Hermes 自身的 DELETE /api/sessions/{id} 删除历史对话，随后备份一次(会话存储检查点 + S3 同步)"""
    out = []
    for cid in [str(x) for x in ids][:200]:
        if not re.fullmatch(r"[A-Za-z0-9_.:-]{1,120}", cid):
            out.append({"id": cid[:120], "error": "bad id"}); continue
        try:
            r = gw("DELETE", f"/api/sessions/{urllib.parse.quote(cid, safe='')}", timeout=60)
            out.append({"id": cid, "deleted": bool(r.get("deleted"))})
        except urllib.error.HTTPError as e:
            out.append({"id": cid, "error": f"HTTP {e.code} {e.read()[:200]!r}"})
        except Exception as e:
            out.append({"id": cid, "error": repr(e)[:200]})
    st["backup_dirty"] = True
    backup("delete_sessions")
    log("delete_sessions", sum(1 for x in out if x.get("deleted")), "of", len(out))
    return {"results": out, "last_backup": st["last_backup"]}


class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _send(self, code, obj):
        b = json.dumps(obj, ensure_ascii=False, default=str).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers(); self.wfile.write(b)

    def log_message(self, *a):
        pass

    def do_GET(self):
        if self.path.startswith("/ping"):
            if PREWARM and not warm_done.is_set():
                return self._send(503, {"status": "Unhealthy"})
            return self._send(200, {"status": "Healthy", "time_of_last_update": int(time.time())})
        self._send(404, {})

    # ---- 流式(text/event-stream，分块传输)：每个事件 "event: <类型>\ndata: <json>\n\n"
    def _chunk(self, b):
        self.wfile.write(f"{len(b):x}\r\n".encode() + b + b"\r\n"); self.wfile.flush()

    def _event(self, ev, obj):
        self._chunk(f"event: {ev}\ndata: {json.dumps(obj, ensure_ascii=False, default=str)}\n\n".encode())

    def _stream_chat(self, body, sid, t_recv=None):
        t_in = time.time()
        seg = Seg(t_recv or t_in); seg.mark("body_read")
        bg = bg_state()
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()
        fresh = st["phase"] != "ready"
        conv = body.get("conversation_id") or ("c-" + time.strftime("%Y%m%d-%H%M%S") + "-" + secrets.token_hex(3))
        meta = {"vm": VM_ID, "cold": fresh, "role": ROLE}
        try:
            if not conv_ok(conv):
                raise ValueError("bad conversation_id")
            self._event("status", {"phase": "restoring" if fresh else "ready", "vm": VM_ID, "cold": fresh,
                                   "conversation_id": conv})
            seg.mark("status_sent")
            ensure_user(sid)
            meta["ensure_s"] = round(time.time() - t_in, 3)
            seg.mark("ensure")
            if fresh:
                meta["timings"] = st["timings"]; meta["restored"] = st["restored"]
            content, system, att_meta = build_turn(sid, body, conv)
            seg.mark("build_turn")
            meta["attachments"] = att_meta
            self._event("status", {"phase": "thinking", "ensure_s": meta["ensure_s"], "attachments": att_meta})
            tok, before = turn_begin(conv)
            seg.mark("outbox_scan")
            t_ready = time.time()
            q = __import__("queue").Queue()

            def pump():                                  # 读 Hermes 流放进队列：主线程据此按 15 s 发 keepalive
                try:
                    for item in chat_stream(conv, content, system):
                        q.put(item)
                except urllib.error.HTTPError as e:
                    q.put(("finish", {"finish": "error", "error": f"HTTP {e.code} {e.read()[:300]!r}"}))
                except Exception as e:
                    q.put(("finish", {"finish": "error", "error": repr(e)[:300]}))
                q.put(None)
            threading.Thread(target=pump, daemon=True).start()
            fin, cnt = {}, {"n": 0, "first": None}
            try:
                self._stream_pump(q, seg, t_in, fin, cnt)
                n_delta, first = cnt["n"], cnt["first"]
                seg.mark("hermes_end")
                turn_no = next_turn()
                st["backup_dirty"] = True
                threading.Thread(target=backup, args=("chat",), daemon=True).start()
                # 取回/上传在全部 delta 发出之后：只影响 done 事件(文件列表)到达时间，不影响首字
                pulled, meta["ci_pull_s"], pinfo = outbox_pull_ci(conv)
                seg.mark("pull")
            finally:
                ob = turn_end(tok, conv, before)
            files = outbox_publish(sid, conv, before["conv"])
            seg.mark("publish")
            meta.update(agent_s=round(time.time() - t_ready, 3), first_delta_s=first, deltas=n_delta,
                        terminal_backend=TERMINAL_BACKEND, ci_pulled=len([p for p in pulled if p.get("local")]),
                        ci_pull_reason=pinfo.get("reason"), ci_pull_sessions=pinfo, outbox=ob,
                        finish=fin.get("finish"), usage=fin.get("usage") or {}, turn=turn_no,
                        total_s=round(time.time() - t_in, 3), seg=seg.d, bg=bg)
            self._event("done", {"conversation_id": conv, "files": files, "error": fin.get("error"), "meta": meta})
        except PermissionError as e:
            self._event("error", {"error": str(e), "code": 403})
        except Exception as e:
            log("stream error", repr(e)[:500])
            self._event("error", {"error": repr(e)[:300]})
        try:
            self._chunk(b"")                              # 分块结束
        except Exception:
            pass

    def _stream_pump(self, q, seg, t_in, fin, cnt):
        """把 Hermes 流(队列)转成 SSE 事件；15 s 无数据发 keepalive。fin 收 finish 信息，cnt 收 delta 数/首字时刻"""
        while True:
            try:
                item = q.get(timeout=15)
            except Exception:
                self._chunk(b": keepalive\n\n"); continue
            if item is None:
                break
            k, v = item
            if k == "open":
                seg.mark("hermes_headers"); continue
            if k == "delta":
                if cnt["first"] is None:
                    cnt["first"] = round(time.time() - t_in, 3)
                    seg.mark("hermes_first_delta")
                cnt["n"] += 1
                self._event("delta", {"text": v})
            elif k == "tool":
                self._event("tool", v)
            elif k == "finish":
                fin.clear(); fin.update(v)

    def do_POST(self):
        t_recv = time.time()
        if not self.path.startswith("/invocations"):
            return self._send(404, {})
        n = int(self.headers.get("Content-Length") or 0)
        try:
            body = json.loads(self.rfile.read(n) or b"{}")
        except Exception:
            body = {}
        rekey_vm_id()
        # 会话身份只认平台注入的头(由 BFF/Runner 用已验证身份计算)，不认 body
        sid = self.headers.get("X-Amzn-Bedrock-AgentCore-Runtime-Session-Id") or ("local-" + VM_ID)
        if body.get("stream") and body.get("action", "chat") == "chat":
            return self._stream_chat(body, sid, t_recv)
        try:
            code, obj = handle(body, sid, t_recv)
        except PermissionError as e:
            code, obj = 403, {"error": str(e)}
        except Exception as e:
            log("handle error", repr(e)[:500])
            code, obj = 500, {"error": repr(e)[:500]}
        if code >= 400:
            # 应用层错误一律以 200 + error 返回：非 2xx 会被 AgentCore 换成不带原因的 RuntimeClientError，调用方看不到原因
            obj = {**obj, "code": code}
            code = 200
        self._send(code, obj)


def on_term(*_):
    """平台回收 VM(空闲超时 / 超过最长存活 / StopRuntimeSession)时发 SIGTERM，留给进程的时间很短(镜像 s6 默认 3 s)。
    数据在每轮结束和后台对账时已经备份；这里只在"自上次备份后还有变化"时补最后一次(只写 S3)"""
    t0 = time.time()

    def alive():                           # 存活心跳：日志里最后一条即进程被杀前的时刻，用来确认宽限时间
        while True:
            time.sleep(0.5)
            log(f"SIGTERM alive +{time.time() - t0:.1f}s")
    threading.Thread(target=alive, daemon=True).start()
    try:
        changed = st["backup_dirty"] or (st["sid"] and data_sig(st["home"]) != st.get("backup_sig"))
        if not st["sid"]:
            log("SIGTERM: no user bound, exit")
        elif not changed:
            log("SIGTERM: no changes since last backup", (st["last_backup"] or {}).get("ts"))
        else:
            log("SIGTERM: final backup")
            backup("sigterm")
            log("SIGTERM backup", st["last_backup"], f"+{time.time() - t0:.1f}s")
    finally:
        probe = float(os.environ.get("ENT_SIGTERM_PROBE_S", "0") or 0)
        if probe > 0:                       # 诊断用：故意多停留，看平台/s6 多久后强制杀进程(日志里最后一条 alive)
            time.sleep(probe)
        stop_gateway(st["gw_proc"]); os._exit(0)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, on_term)
    log("boot role", ROLE, "model", MODEL_PROVIDER, MODEL, "session_home", SESSION_HOME or "(k8s mode)", "terminal", TERMINAL_BACKEND)
    if SESSION_HOME:
        threading.Thread(target=prewarm if PREWARM else warm_done.set, daemon=True).start()
    else:
        warm_done.set()
        threading.Thread(target=ensure_user, args=(None,), daemon=True).start()   # k8s：开机即起网关
    ThreadingHTTPServer(("0.0.0.0", 8080), H).serve_forever()
