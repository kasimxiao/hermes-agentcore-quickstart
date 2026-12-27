"""企业本地工具(stdio MCP，Hermes 里显示为 mcp_org_local_*)：定时任务 + 个人 MCP 管理。

身份：sid 由 shim 在首个请求时写入 HERMES_HOME/ent/.sid(= 平台头 X-Amzn-Bedrock-AgentCore-Runtime-Session-Id，BFF 依据已验证 JWT 计算)，
工具参数里没有任何"用户/会话"字段，模型无法指定别人。即使 agent 用 shell 直接调 AWS API，
执行角色策略也把 Scheduler 名字前缀、S3 前缀、Secrets 名字都绑定到 ${aws:AgentCoreRuntimeSourceSid}(IAM 兜底)。
"""
import datetime as dt, json, os, re, secrets, urllib.parse
import boto3, yaml
from mcp.server.fastmcp import FastMCP

HOME = os.environ.get("ENT_HOME", "")
ROLE = os.environ.get("ENT_ROLE", "")
REGION = os.environ.get("AWS_REGION", "us-east-1")
GROUP = os.environ.get("ENT_SCHED_GROUP", "")  # 每岗位一个 Scheduler 组，Runner 据组名判定岗位
RUNNER = os.environ.get("ENT_RUNNER_ARN", "")
SCHED_ROLE = os.environ.get("ENT_SCHEDULER_ROLE_ARN", "")
TZ = os.environ.get("ENT_SCHED_TZ") or "Asia/Shanghai"        # 默认时区(config.env 的 SCHEDULE_TIMEZONE)
MAX_TASKS = int(os.environ.get("ENT_SCHED_MAX") or 20)        # 每用户每岗位最多几个定时任务
POLICY = json.loads(os.environ.get("ENT_PERSONAL_MCP_POLICY", '{"mode":"disabled"}'))
STDIO_ALLOW = [x for x in os.environ.get("ENT_STDIO_ALLOW", "").split(":") if x]
PMCP = os.path.join(HOME, "ent", "personal-mcp.yaml")

mcp = FastMCP(name="org-local")
# 定时任务工具只在部署了 Scheduler + Runner 时注册(config.env SCHEDULED_TASKS=enabled，默认开；
# 关掉后 runtime 里没有 ENT_RUNNER_ARN，模型看不到这三个工具)
_cron_tool = mcp.tool() if os.environ.get("ENT_RUNNER_ARN") else (lambda f: f)


_cf = None


def _creds_mod():
    """共享凭证(与 shim / 插件同一份实现 ci_files.SharedCredentials)：以 .sid 内容分代，快照前的执行角色凭证在会话绑定后作废；
    取凭证在整台 VM 内串行 + 有限重试(元数据服务并发取凭证会超时)。加载失败返回 None(退回每次新 Session)"""
    global _cf
    if _cf is None:
        try:
            import importlib.util
            p = os.path.join(os.environ.get("ENT_PLUGIN_SRC", "/opt/ent/hermes-plugins"), "agentcore_ci", "ci_files.py")
            spec = importlib.util.spec_from_file_location("agentcore_ci_files", p)
            m = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(m)
            m.shared_credentials(_sid)
            _cf = m
        except Exception:
            _cf = False
    return _cf or None


def _c(svc):
    m = _creds_mod()
    if m:
        return m.aws_client(svc, REGION)                    # 每次新客户端，凭证复用(按会话分代)
    return boto3.Session(region_name=REGION).client(svc)


def _sid():
    """本进程在快照前启动，sid 首个请求时才确定 → 每次调用现读(会话内不变)"""
    try:
        return open(os.path.join(HOME, "ent", ".sid")).read().strip()
    except FileNotFoundError:
        return ""


def _task_id(name):
    return name.rsplit("-", 1)[1]


@_cron_tool
def schedule_task(prompt: str, in_minutes: int = 0, run_at: str = "", cron: str = "", title: str = "",
                  timezone: str = "") -> dict:
    """创建定时任务：到点后以当前用户身份在其个人会话里执行 prompt，结果写入用户历史(会话 cron-<任务ID>-*)与 S3 cron-output。
    三选一：in_minutes=N(N 分钟后执行一次)；run_at="2026-12-18T09:00:00"(按 timezone 执行一次)；
    cron="0 9 ? * MON-FRI *"(EventBridge cron 表达式，6 段：分 时 日 月 周 年，日/周其一必须为 ?，按 timezone 周期执行)。
    timezone 缺省为部署配置的默认时区。prompt 要写成到点后能独立执行的完整指令(执行时没有当前对话的上下文)。"""
    SID = _sid()
    timezone = timezone or TZ
    if not SID:
        return {"error": "缺少会话身份"}
    if not prompt.strip():
        return {"error": "prompt 不能为空"}
    if cron:
        expr = f"cron({cron})"
    elif in_minutes > 0:
        t = dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=in_minutes)
        expr, timezone = f"at({t.strftime('%Y-%m-%dT%H:%M:%S')})", "UTC"
    elif run_at:
        expr = f"at({run_at[:19]})"
    else:
        return {"error": "需要 in_minutes / run_at / cron 之一"}
    if len(list_tasks().get("tasks", [])) >= MAX_TASKS:
        return {"error": f"每个用户最多 {MAX_TASKS} 个定时任务，请先 delete_task 删掉不用的"}
    name = f"{SID}-{secrets.token_hex(4)}"
    # Input 里只放 schedule ARN 占位符(平台到点替换)；Runner 以 GetSchedule 读到的真实配置为准，不信任 Input 里的其他字段
    inp = {"schedule_arn": "<aws.scheduler.schedule-arn>", "scheduled_time": "<aws.scheduler.scheduled-time>",
           "prompt": prompt}
    try:
        _c("scheduler").create_schedule(
            Name=name, GroupName=GROUP, ScheduleExpression=expr, ScheduleExpressionTimezone=timezone,
            FlexibleTimeWindow={"Mode": "OFF"}, State="ENABLED", ActionAfterCompletion="NONE",
            Description=json.dumps({"title": title or prompt[:40], "role": ROLE}, ensure_ascii=False)[:512],
            Target={"Arn": RUNNER, "RoleArn": SCHED_ROLE, "Input": json.dumps(inp, ensure_ascii=False),
                    "RetryPolicy": {"MaximumRetryAttempts": 2, "MaximumEventAgeInSeconds": 3600}})
    except Exception as e:                       # 表达式/时区写错等：把平台的报错原样给模型，让它改了重试
        return {"error": str(e)[:400], "expression": expr, "timezone": timezone}
    return {"task_id": _task_id(name), "expression": expr, "timezone": timezone, "title": title or prompt[:40]}


@_cron_tool
def list_tasks() -> dict:
    """列出当前用户的定时任务"""
    SID = _sid()
    if not SID:
        return {"error": "缺少会话身份"}
    sch = _c("scheduler")
    out, tok = [], None
    while True:
        r = sch.list_schedules(GroupName=GROUP, NamePrefix=SID + "-", **({"NextToken": tok} if tok else {}))
        for s in r["Schedules"]:
            g = sch.get_schedule(GroupName=GROUP, Name=s["Name"])
            try:
                title = json.loads(g.get("Description") or "{}").get("title")
            except Exception:
                title = g.get("Description")
            out.append({"task_id": _task_id(s["Name"]), "title": title, "expression": g["ScheduleExpression"],
                        "timezone": g.get("ScheduleExpressionTimezone"), "state": g["State"],
                        "prompt": json.loads(g["Target"]["Input"]).get("prompt")})
        tok = r.get("NextToken")
        if not tok:
            return {"tasks": out}


@_cron_tool
def delete_task(task_id: str) -> dict:
    """删除当前用户的一个定时任务(task_id 来自 list_tasks)"""
    if not re.fullmatch(r"[0-9a-f]{8}", task_id):
        return {"error": "task_id 格式不对"}
    try:
        _c("scheduler").delete_schedule(GroupName=GROUP, Name=f"{_sid()}-{task_id}")
    except Exception as e:
        return {"error": str(e)[:300]}
    return {"deleted": task_id}


def _load():
    if os.path.isfile(PMCP):
        return yaml.safe_load(open(PMCP)) or {}
    return {}


def _check(name, url, command):
    if name.startswith("org-") or not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,30}", name):
        return "名字需小写字母数字/连字符，且不能以 org- 开头"
    mode = POLICY.get("mode")
    if mode == "disabled":
        return f"岗位 {ROLE} 禁用个人 MCP"
    if url:
        u = urllib.parse.urlparse(url)
        if u.scheme != "https":
            return "只允许 https"
        if mode == "allowlist" and not any(u.hostname == d or (u.hostname or "").endswith("." + d) for d in POLICY.get("domains", [])):
            return f"域名 {u.hostname} 不在岗位的允许列表 {POLICY.get('domains')}"
    if command and command not in STDIO_ALLOW:
        return f"stdio 只允许镜像预装命令 {STDIO_ALLOW}(不允许 npx/uvx 现装)"
    return None


@mcp.tool()
def personal_mcp_add(name: str, url: str = "", headers: dict | None = None, command: str = "", args: list | None = None) -> dict:
    """添加/覆盖个人 MCP 服务器(跨会话保存)。远程 HTTP：url=https://...，headers 里的凭证必须写成 ${变量名}，
    变量值由用户在门户「个人凭证」里保存(Secrets Manager)，不要把明文密钥写进来。stdio 只允许镜像预装命令。
    新对话里生效(约 1 分钟内)。"""
    err = _check(name, url, command)
    if err:
        return {"error": err}
    for v in (headers or {}).values():
        if re.search(r"(?i)(bearer\s+[A-Za-z0-9._-]{16,}|sk-[A-Za-z0-9]{16,}|ghp_[A-Za-z0-9]{20,})", str(v)) and "${" not in str(v):
            return {"error": "检测到疑似明文凭证，请改成 ${VAR} 引用并在门户保存凭证值"}
    d = _load(); d.setdefault("servers", {})
    d["servers"][name] = {"url": url, **({"headers": headers} if headers else {})} if url else \
        {"command": command, "args": args or []}
    os.makedirs(os.path.dirname(PMCP), exist_ok=True)
    tmp = PMCP + ".tmp"
    yaml.safe_dump(d, open(tmp, "w"), allow_unicode=True)
    os.replace(tmp, PMCP)
    return {"saved": name, "file": PMCP, "note": "约 1 分钟内生效，请在新对话中使用"}


@mcp.tool()
def personal_mcp_list() -> dict:
    """列出个人 MCP 配置、岗位外联策略，以及已保存的个人凭证变量名(不含值)"""
    names = []
    try:
        v = _c("secretsmanager").get_secret_value(SecretId=f"{os.environ.get('ENT_SECRET_PREFIX', 'hermes-qs/users').rstrip('/')}/{_sid()}/mcp")["SecretString"]
        names = sorted(json.loads(v))
    except Exception:
        pass
    return {"servers": _load().get("servers", {}), "policy": POLICY, "secret_vars": names}


@mcp.tool()
def personal_mcp_remove(name: str) -> dict:
    """删除一个个人 MCP 服务器"""
    d = _load()
    if name in d.get("servers", {}):
        del d["servers"][name]
        yaml.safe_dump(d, open(PMCP, "w"), allow_unicode=True)
        return {"removed": name}
    return {"error": "不存在"}


if __name__ == "__main__":
    mcp.run()
