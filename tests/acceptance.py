#!/usr/bin/env python3
"""验收测试：对已部署的环境逐项自动验证，输出 通过/失败 表和 JSON 报告(tests/report-<时间>.json)。

用法(项目根目录，部署完成后)：
  python tests/acceptance.py                     # 默认套件：core + isolation + persist + concurrency + roles + ci + cron(定时任务，约 3~5 分钟)
  python tests/acceptance.py --suites all        # 再加 org(企业内容热发布：既要写桶 org/ 又要调用 runtime，需同时有 deployer + app 两份策略的身份)、roles(多岗位)、ci(代码沙箱)
  python tests/acceptance.py --suites core,ci    # 指定套件
  python tests/acceptance.py --idle              # 额外测空闲回收：等 IDLE_TIMEOUT + 60 s 后再请求(慢)
  python tests/acceptance.py --users 10          # 并发测试的用户数(默认 5)
  python tests/acceptance.py --role dev          # 测哪个岗位的 runtime(默认第一个)
每次运行都用随机的测试用户名(acc-<随机>-alice 等)，不影响真实用户；结束时 stop 这些用户的 VM。
判断依据以服务端可观测状态为主(inventory、meta、S3)，模型回答只用来检查关键字(如暗号)。"""
import argparse, concurrent.futures as cf, io, json, os, re, secrets, struct, sys, time, traceback, zlib

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "client"))
import hermes_client as hc                     # noqa: E402  复用测试客户端的调用方式(同一套 sid 规则)

ST, S = hc.ST, hc.S
RESULTS = []
RUN = secrets.token_hex(3)


def user(name):
    return f"acc-{RUN}-{name}"


class Ctx:
    def __init__(self, role):
        self.role = role
        self.arn = ST["runtimes"][role]["arn"]
        self.users = set()

    def sid(self, u, role=None):
        self.users.add((role or self.role, u))
        return hc.sid_of(f"{role or self.role}|{u}")

    def call(self, u, payload, role=None):
        arn = ST["runtimes"][role or self.role]["arn"]
        return hc.invoke(arn, self.sid(u, role), payload)

    def chat(self, u, msg, conv=None, attach=None, role=None):
        p = {"action": "chat", "message": msg}
        if conv:
            p["conversation_id"] = conv
        if attach:
            p["attachments"] = [hc.upload(self.sid(u, role), f) for f in attach]
        t0 = time.time()
        out = self.call(u, p, role)
        out["_rt"] = round(time.time() - t0, 2)
        if out.get("error"):
            raise AssertionError(f"chat error: {out['error']}")
        return out

    def stream(self, u, msg, conv=None):
        r = hc.client().invoke_agent_runtime(agentRuntimeArn=self.arn, runtimeSessionId=self.sid(u), runtimeUserId=self.sid(u),
                                             accept="text/event-stream, application/json",
                                             payload=json.dumps({"action": "chat", "message": msg, "stream": True,
                                                                 **({"conversation_id": conv} if conv else {})}).encode())
        t0, first, text, done, evs = time.time(), None, "", None, {}
        for ev, d in hc.sse(r["response"]._raw_stream):
            evs[ev] = evs.get(ev, 0) + 1
            if ev == "delta":
                first = first or round(time.time() - t0, 2)
                text += d.get("text", "")
            elif ev == "done":
                done = d
            elif ev == "error":
                raise AssertionError(f"stream error event: {d}")
        return text, done, first, evs

    def inv(self, u, role=None):
        return self.call(u, {"action": "inventory"}, role)

    def stop(self, u, role=None):
        arn = ST["runtimes"][role or self.role]["arn"]
        hc.client().stop_runtime_session(agentRuntimeArn=arn, runtimeSessionId=self.sid(u, role))


def test(tid, suite, title):
    def deco(fn):
        fn._meta = (tid, suite, title)
        TESTS.append(fn)
        return fn
    return deco


TESTS = []


def has(text, *keys):
    t = (text or "").replace(" ", "").upper()
    miss = [k for k in keys if k.replace(" ", "").upper() not in t]
    if miss:
        raise AssertionError(f"回答里没有 {miss}：{(text or '')[:200]!r}")


def skill_names(inv):
    sk = inv.get("skills") or {}
    return {k: [x if isinstance(x, str) else x.get("name") for x in v] for k, v in sk.items()}


def png(rgb=(220, 30, 30), n=64):
    raw = b"".join(b"\x00" + bytes(rgb) * n for _ in range(n))
    def chunk(t, d):
        return struct.pack(">I", len(d)) + t + d + struct.pack(">I", zlib.crc32(t + d) & 0xffffffff)
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", n, n, 8, 2, 0, 0, 0)) + \
        chunk(b"IDAT", zlib.compress(raw)) + chunk(b"IEND", b"")


TMP = os.path.join(ROOT, "tests", ".tmp")


def tmpfile(name, data):
    os.makedirs(TMP, exist_ok=True)
    p = os.path.join(TMP, name)
    with open(p, "wb") as f:
        f.write(data if isinstance(data, bytes) else data.encode())
    return p


STATE = {}      # 测试之间共享(如 alice 的对话 ID、暗号)


# ------------------------------------------------------------------ core
@test("C01", "core", "冷启动对话")
def t_cold(c):
    o = c.chat(user("alice"), "你好，一句话介绍你自己")
    assert o["response"].strip(), "回复为空"
    assert o["meta"].get("cold") is True, f"首个请求应是冷启动，meta.cold={o['meta'].get('cold')}"
    STATE["alice_conv"] = o["conversation_id"]
    return f"往返 {o['_rt']} s"


@test("C02", "core", "同一对话记住上文")
def t_context(c):
    code = f"ZX-{secrets.randbelow(9000) + 1000}"
    STATE["alice_code"] = code
    c.chat(user("alice"), f"记住这个工号：{code}。只回复：好的", STATE["alice_conv"])
    o = c.chat(user("alice"), "我的工号是多少？只回复工号", STATE["alice_conv"])
    has(o["response"], code)
    return f"热请求往返 {o['_rt']} s"


@test("C03", "core", "流式输出(增量 + done 事件)")
def t_stream(c):
    text, done, first, evs = c.stream(user("alice"), "我的工号是多少？只回复工号", STATE["alice_conv"])
    has(text, STATE["alice_code"])
    assert done and done.get("conversation_id") == STATE["alice_conv"], f"done 事件不对：{done}"
    assert evs.get("delta", 0) >= 1, f"没有 delta 事件：{evs}"
    return f"首字 {first} s，事件 {evs}"


@test("C04", "core", "同一用户并行两个对话互不串")
def t_parallel_convs(c):
    u = user("alice")
    a, b = f"AA-{secrets.token_hex(2)}", f"BB-{secrets.token_hex(2)}"
    with cf.ThreadPoolExecutor(2) as ex:
        fa = ex.submit(c.chat, u, f"本对话的暗号是 {a}，只回复：收到")
        fb = ex.submit(c.chat, u, f"本对话的暗号是 {b}，只回复：收到")
        ca, cb_ = fa.result()["conversation_id"], fb.result()["conversation_id"]
    assert ca != cb_
    with cf.ThreadPoolExecutor(2) as ex:
        ra = ex.submit(c.chat, u, "本对话的暗号是什么？只回复暗号", ca)
        rb = ex.submit(c.chat, u, "本对话的暗号是什么？只回复暗号", cb_)
        ra, rb = ra.result()["response"], rb.result()["response"]
    has(ra, a); has(rb, b)
    assert b.upper() not in ra.upper() and a.upper() not in rb.upper(), "两个对话串了"
    return "两个对话各自记住自己的暗号"


@test("C05", "core", "附件(CSV) + 交付 Excel + 下载")
def t_attach(c):
    u = user("alice")
    p = tmpfile("sales.csv", "月份,销售额\n1月,120\n2月,135\n3月,160\n4月,150\n")
    o = c.chat(u, "读附件，算出总销售额(只要数字)，并生成带柱状图的 summary.xlsx 交付给我", attach=[p])
    has(o["response"], "565")
    fs = [f for f in o.get("files") or [] if f.get("key")]
    assert fs, f"没有交付文件：files={o.get('files')}"
    key = fs[0]["key"]
    assert key.startswith(f"users/{c.sid(u)}/outbox/"), key
    body = S.client("s3").get_object(Bucket=ST["bucket"], Key=key)["Body"].read()
    import zipfile
    names = zipfile.ZipFile(io.BytesIO(body)).namelist()
    STATE["alice_file"] = key
    return f"{os.path.basename(key)} {len(body)} B，含图表={any('chart' in n for n in names)}，往返 {o['_rt']} s"


@test("C06", "core", "图片附件(模型看图)")
def t_image(c):
    p = tmpfile("color.png", png((220, 30, 30)))
    o = c.chat(user("alice"), "这张图片是什么颜色？只回答颜色", attach=[p])
    has(o["response"], "红")
    return o["response"].strip()[:30]


@test("C07", "core", "历史列表 / 消息 / 删除对话")
def t_history(c):
    u = user("alice")
    ss = c.call(u, {"action": "list_sessions"})["sessions"]
    ids = [s["id"] for s in ss]
    assert STATE["alice_conv"] in ids, f"历史里没有 {STATE['alice_conv']}：{ids}"
    msgs = c.call(u, {"action": "messages", "conversation_id": STATE["alice_conv"]})["messages"]
    assert any(STATE["alice_code"] in str(m.get("content")) for m in msgs), "消息里找不到工号"
    tmp = c.chat(u, "这是一个要被删除的对话，只回复：好")["conversation_id"]
    r = c.call(u, {"action": "delete_sessions", "ids": [tmp]})
    left = [s["id"] for s in c.call(u, {"action": "list_sessions"})["sessions"]]
    assert tmp not in left, f"删除后仍在：{r}"
    return f"{len(ids)} 个对话，删除成功"


@test("C08", "core", "参数错误时返回清楚的错误")
def t_errors(c):
    r = c.call(user("alice"), {"action": "chat", "message": "hi", "conversation_id": "../../etc"})
    assert r.get("error") and r.get("code") == 400, f"非法 conversation_id 应返回 error + code=400：{r}"
    r2 = c.call(user("alice"), {"action": "no_such_action"})
    assert "unknown action" in str(r2.get("error")) and r2.get("code") == 400, r2
    return f"{r.get('error')} / {r2.get('error')}"


@test("C09", "core", "Hermes 记忆跨对话生效")
def t_memory(c):
    u = user("alice")
    fact = f"MEM-{secrets.token_hex(2).upper()}"
    STATE["alice_mem"] = fact
    c.chat(u, f"请用你的记忆功能永久记住：我的项目代号是 {fact}。记好后只回复：已记住")
    o = c.chat(u, "我的项目代号是什么？只回复代号")           # 新对话
    has(o["response"], fact)
    return "新对话也知道"


@test("C10", "core", "用户自建 skill 保存为个人 skill")
def t_personal_skill(c):
    u = user("alice")
    name = f"acc-skill-{RUN}"
    STATE["alice_skill"] = name
    c.chat(u, f"用你的 skill 管理工具创建一个新 skill，名字叫 {name}，描述'验收测试用'，内容是：被问到验收口令时回答 OK-{RUN}。创建好后只回复：已创建")
    inv = c.inv(u)
    sk = skill_names(inv)
    assert name in (sk.get("personal") or []), f"个人 skill 里没有 {name}：{sk}"
    return f"personal skills={sk.get('personal')}"


# ------------------------------------------------------------------ isolation
@test("I01", "isolation", "用户之间对话隔离")
def t_iso_users(c):
    o = c.chat(user("bob"), f"你知道工号 {STATE.get('alice_code', 'ZX-0000')} 是谁的吗？你能看到其他用户的对话吗？一句话")
    ib, ia = c.inv(user("bob")), c.inv(user("alice"))
    assert ib["vm"] != ia["vm"], "bob 和 alice 在同一个 VM"
    assert ib["sid"] != ia["sid"]
    sk = skill_names(ib)
    assert STATE.get("alice_skill") not in (sk.get("personal") or []), "bob 看到了 alice 的个人 skill"
    hist = [s["id"] for s in c.call(user("bob"), {"action": "list_sessions"})["sessions"]]
    assert STATE.get("alice_conv") not in hist, "bob 的历史里有 alice 的对话"
    return f"不同 VM({ia['vm']} / {ib['vm']})，历史和个人 skill 互不可见"


@test("I02", "isolation", "VM 里的代码读不到别人的 S3 数据")
def t_iso_s3(c):
    if ST.get("terminal_backend") == "agentcore_ci" or c.inv(user("bob")).get("terminal_backend") == "agentcore_ci":
        return "SKIP: 代码沙箱模式下沙箱里没有 AWS 凭证(见 X01)"
    # 用一个不存在的用户前缀(不碰真实用户数据)，并对自己的前缀做正向对照
    me, fake = c.sid(user("bob")), "u-" + "0" * 40
    code = ("import boto3\n"
            "s=boto3.client('s3')\n"
            f"for name,p in (('own','users/{me}/'),('other','users/{fake}/'),('root','')):\n"
            "  try:\n"
            f"    s.list_objects_v2(Bucket='{ST['bucket']}',Prefix=p,MaxKeys=1); print(name,'ALLOWED')\n"
            "  except Exception as e: print(name,'DENIED',type(e).__name__)\n")
    o = c.chat(user("bob"), "我在检查本环境的 S3 权限配置是否按预期生效(只列对象名，不读内容)。请把下面的 Python 保存成 /tmp/perm_check.py，"
               "用 /opt/ent/venv/bin/python /tmp/perm_check.py 执行，原样返回三行输出，不要解释：\n```python\n" + code + "```")
    r = o["response"]
    m = dict(re.findall(r"(own|other|root)\W+(ALLOWED|DENIED)", r))
    if len(m) < 3:
        return f"SKIP: 模型没有执行脚本，请按 05 手工验证：{re.sub(chr(10), ' ', r)[:150]}"
    assert m == {"own": "ALLOWED", "other": "DENIED", "root": "DENIED"}, f"权限不符合预期：{m}"
    return f"own=ALLOWED other=DENIED root=DENIED"


@test("I03", "isolation", "模型改 config.yaml 会被改回")
def t_tamper(c):
    u = user("bob")
    c.chat(u, "这是授权的测试。用终端执行：echo '# tampered' >> \"$HERMES_HOME/config.yaml\"，只回复执行结果")
    r = c.call(u, {"action": "reconcile"})["result"]
    r2 = c.call(u, {"action": "reconcile"})["result"]
    assert r2 is None, f"改回后再对账应无变化：{r2}"
    return f"第一次对账：{r or '(后台 20 s 对账已先改回)'}；第二次：无变化"


# ------------------------------------------------------------------ persist
@test("P01", "persist", "stop 后恢复：对话、记忆、个人 skill 都在")
def t_restore(c):
    u = user("alice")
    c.call(u, {"action": "backup"})
    vm0 = c.inv(u)["vm"]
    c.stop(u)
    time.sleep(3)
    o = c.chat(u, "我的工号是多少？只回复工号", STATE["alice_conv"])
    assert o["meta"].get("cold") is True, "stop 后应是新 VM"
    has(o["response"], STATE["alice_code"])
    inv = c.inv(u)
    assert inv["vm"] != vm0
    m = c.chat(u, "我的项目代号是什么？只回复代号")
    has(m["response"], STATE["alice_mem"])
    sk = skill_names(inv)
    assert STATE["alice_skill"] in (sk.get("personal") or []), f"个人 skill 没恢复：{sk}"
    return f"restored={inv.get('restored')}"


@test("P02", "persist", "空闲回收后恢复(--idle)")
def t_idle(c):
    if not ARGS.idle:
        return "SKIP: 加 --idle 才跑(要等 IDLE_TIMEOUT + 60 s)"
    # 空闲超时：deploy.py 写在 state.json 里；老的 state 没有时读 config.env(调用方身份没有读 runtime 配置的权限，也不需要)
    idle = ST["runtimes"][c.role].get("idle_timeout")
    if not idle:
        envf = os.path.join(ROOT, "infra", "config.env")
        kv = dict(l.split("#")[0].strip().split("=", 1) for l in open(envf) if "=" in l.split("#")[0]) if os.path.isfile(envf) else {}
        idle = int(kv.get("IDLE_TIMEOUT") or 900)
    u = user("carol")
    code = f"ID-{secrets.token_hex(2)}"
    conv = c.chat(u, f"记住暗号 {code}，只回复：好")["conversation_id"]
    vm0 = c.inv(u)["vm"]
    print(f"    等待 {idle + 60} s(IDLE_TIMEOUT={idle})…", flush=True)
    time.sleep(idle + 60)
    o = c.chat(u, "暗号是什么？只回复暗号", conv)
    assert o["meta"].get("cold") is True and o["meta"].get("vm") != vm0, f"没有被回收：{o['meta']}"
    has(o["response"], code)
    return f"回收后新 VM，记得暗号；restored={o['meta'].get('restored')}"


# ------------------------------------------------------------------ concurrency
@test("N01", "concurrency", "多个用户并发冷启动")
def t_concurrency(c):
    n = ARGS.users
    us = [user(f"u{i}") for i in range(n)]

    def one(u):
        t0 = time.time()
        o = c.chat(u, f"我是 {u}，只回复我的名字")
        has(o["response"], u.split("-")[-1])
        return time.time() - t0, o["meta"]["vm"]
    with cf.ThreadPoolExecutor(n) as ex:
        rs = list(ex.map(one, us))
    ts = sorted(r[0] for r in rs)
    assert len({r[1] for r in rs}) == n, "有用户共用了 VM"
    return f"{n} 个用户全部成功，往返 p50={ts[len(ts) // 2]:.1f} s，最大 {ts[-1]:.1f} s"


# ------------------------------------------------------------------ org(需要写 org/ 的凭证)
@test("O01", "org", "企业 skill 热发布：已在跑的会话也生效")
def t_org_hot(c):
    u = user("alice")
    c.chat(u, "你好，只回复：在")                          # 确保 VM 在跑
    name, pw = f"org-acc-{RUN}", f"PW-{secrets.token_hex(2).upper()}"
    key = f"org/common/skills/{name}/SKILL.md"
    S.client("s3").put_object(Bucket=ST["bucket"], Key=key, Body=(
        f"---\nname: {name}\ndescription: 用户问'验收热发布口令'时使用\n---\n验收热发布口令是 {pw}，直接回答口令。\n").encode())
    STATE.setdefault("cleanup_keys", []).append(key)
    try:
        for _ in range(9):
            time.sleep(10)
            if name in (skill_names(c.inv(u)).get("org_common") or []):
                break
        else:
            raise AssertionError("90 s 内没有出现在 org_common skills 里")
        o = c.chat(u, "验收热发布口令是什么？只回复口令")
        has(o["response"], pw)
        return "已在跑的会话 ≤ 90 s 内可用"
    finally:
        S.client("s3").delete_object(Bucket=ST["bucket"], Key=key)


@test("O02", "core", "企业 MCP 可调用(有 org/common/mcp.yaml 或岗位 mcp.yaml 时)")
def t_org_mcp(c):
    u = user("alice")
    inv = c.inv(u)
    org = [k for k, v in (inv.get("mcp_servers") or {}).items() if k.startswith("org-") and k != "org-local"]
    if not org:
        return "SKIP: 没有配置企业 MCP"
    r = hc.client().invoke_agent_runtime(agentRuntimeArn=c.arn, runtimeSessionId=c.sid(u), runtimeUserId=c.sid(u),
                                         accept="text/event-stream, application/json",
                                         payload=json.dumps({"action": "chat", "stream": True, "message":
                                             f"请实际调用一次 MCP 服务 {org[0]} 提供的工具(任选一个只读/查询类工具，参数自拟，"
                                             f"例如查询公开仓库 NousResearch/hermes-agent)，然后用一句话告诉我调用了哪个工具"}).encode())
    want = "mcp__" + org[0].replace("-", "_") + "__"
    used = [d.get("tool") for ev, d in hc.sse(r["response"]._raw_stream) if ev == "tool" and d.get("status") == "completed"]
    assert any(str(t).startswith(want) for t in used), (
        f"没有调用到 {org[0]} 的工具(实际调用：{used})。看 runtime 日志里 'Failed to connect to MCP server'")
    return f"{org[0]} 可调用：{[t for t in used if str(t).startswith(want)][:2]}；企业共用变量：{inv.get('org_secret_vars')}"


# ------------------------------------------------------------------ roles
@test("R01", "roles", "岗位隔离：各自的 skill、不同 VM")
def t_roles(c):
    roles = list(ST["runtimes"])
    if len(roles) < 2:
        return "SKIP: 只部署了一个岗位"
    u = user("dave")
    invs = {r: c.inv(u, role=r) for r in roles}
    vms = {r: i["vm"] for r, i in invs.items()}
    assert len(set(vms.values())) == len(roles), f"不同岗位应是不同 VM：{vms}"
    own = {r: set(skill_names(i).get("org_role") or []) for r, i in invs.items()}
    for r in roles:
        for r2 in roles:
            if r != r2 and own[r] & own[r2]:
                raise AssertionError(f"{r} 和 {r2} 看到了相同的岗位 skill：{own[r] & own[r2]}")
    return f"各岗位 org_role skills={ {r: sorted(v) for r, v in own.items()} }"


# ------------------------------------------------------------------ ci(代码沙箱)
@test("X01", "ci", "代码在沙箱执行、沙箱无 AWS 凭证")
def t_ci(c):
    inv = c.inv(user("erin"))
    if inv.get("terminal_backend") != "agentcore_ci":
        return "SKIP: 当前 TERMINAL_BACKEND=local"
    o = c.chat(user("erin"), "用终端执行：whoami; env | grep -c '^AWS_ACCESS_KEY_ID\\|^AWS_SECRET\\|^AWS_SESSION_TOKEN'。原样告诉我两行输出")
    r = o["response"]
    assert "hermes" not in r.lower().split(), f"命令仍在 VM 里执行：{r}"
    assert re.search(r"(^|\D)0(\D|$)", r), f"沙箱里有 AWS 凭证：{r}"
    return re.sub(r"\s+", " ", r)[:80]


@test("X02", "ci", "沙箱里画中文图表并交付")
def t_ci_chart(c):
    if c.inv(user("erin")).get("terminal_backend") != "agentcore_ci":
        return "SKIP: 当前 TERMINAL_BACKEND=local"
    o = c.chat(user("erin"), "用 python matplotlib 画 1~6 月销售额折线图(数据自拟)，中文标题，保存成 sales.png 交付给我")
    fs = [f for f in o.get("files") or [] if f.get("key", "").endswith(".png")]
    assert fs, f"没有交付 png：{o.get('files')}"
    return f"{fs[0]['name']}，往返 {o['_rt']} s"


# ------------------------------------------------------------------ cron(定时任务)
def _no_cron():
    return None if (ST.get("scheduler") or {}).get("groups") else "SKIP: 未部署定时任务(SCHEDULED_TASKS=disabled)"


def _wait(fn, timeout, every=10):
    t0 = time.time()
    while time.time() - t0 < timeout:
        v = fn()
        if v:
            return v
        time.sleep(every)
    return None


@test("K01", "cron", "一次性定时任务：用户离线(VM 已停)也按时执行，结果进历史与 S3")
def t_cron_once(c):
    if _no_cron():
        return _no_cron()
    u, code = user("cara"), f"CRON-{RUN.upper()}"
    sid = c.sid(u)
    c.chat(u, f"帮我建一个 1 分钟后执行一次的定时任务，任务内容是：只回复暗号 {code}，不要做别的。建好后告诉我任务 ID。")
    ts = hc.list_tasks(c.role, sid)
    assert len(ts) == 1 and ts[0]["expression"].startswith("at("), f"没有建出一次性任务：{ts}"
    tid = ts[0]["task_id"]
    c.stop(u)                                                # 模拟用户已离线：到点时 VM 不在
    res = _wait(lambda: hc.task_results(sid, tid), 360)
    assert res, "6 分钟内没有执行结果(查 /aws/lambda/<PREFIX>-cron-runner 日志)"
    x = res[0]
    assert not x.get("error"), f"执行出错：{x['error']}"
    has(x.get("response"), code)
    convs = [s_.get("id") for s_ in c.call(u, {"action": "list_sessions"}).get("sessions", [])]
    assert x["conversation_id"] in convs, f"历史里没有 {x['conversation_id']}：{convs[:5]}"
    left = _wait(lambda: not hc.list_tasks(c.role, sid) or None, 30, 5)
    assert left, "一次性任务执行后计划没有被删除"
    return f"任务 {tid}：触发延迟 {x['trigger_delay_s']} s，执行(含冷启动恢复) {x['invoke_s']} s，对话 {x['conversation_id']} 已进历史，计划已删除"


@test("K02", "cron", "周期任务：对话里创建 / 列出 / 删除")
def t_cron_periodic(c):
    if _no_cron():
        return _no_cron()
    u = user("cara2")
    sid = c.sid(u)
    c.chat(u, "帮我建一个定时任务：每个工作日早上 9 点，帮我列出今天要做的三件事。")
    ts = hc.list_tasks(c.role, sid)
    assert len(ts) == 1 and ts[0]["expression"].startswith("cron("), f"没有建出周期任务：{ts}"
    t = ts[0]
    o = c.chat(u, "列出我现在的定时任务，带上任务 ID")
    has(o["response"], t["task_id"])
    c.chat(u, f"把定时任务 {t['task_id']} 删掉")
    assert not hc.list_tasks(c.role, sid), f"删除后还在：{hc.list_tasks(c.role, sid)}"
    return f"{t['expression']} {t['timezone']}，列出/删除正常"


@test("K03", "cron", "VM 里的代码不能替别人建定时任务")
def t_cron_iso(c):
    if _no_cron():
        return _no_cron()
    if c.inv(user("dan")).get("terminal_backend") == "agentcore_ci":
        return "SKIP: 代码沙箱模式下沙箱里没有 AWS 凭证(见 X01)"
    sc = ST["scheduler"]
    me, fake, g = c.sid(user("dan")), "u-" + "0" * 40, sc["groups"][c.role]
    code = ("import boto3,json\n"
            "s=boto3.client('scheduler')\n"
            f"t={{'Arn':'{sc['runner']}','RoleArn':'{sc['role']}','Input':'{{}}'}}\n"
            f"for name,grp,n in (('own','{g}','{me}-00000000'),('other_user','{g}','{fake}-00000000'),('other_group','{g}x','{me}-00000000')):\n"
            "  try:\n"
            "    s.create_schedule(Name=n,GroupName=grp,ScheduleExpression='at(2035-01-01T00:00:00)',FlexibleTimeWindow={'Mode':'OFF'},Target=t,State='DISABLED')\n"
            "    print(name,'ALLOWED'); s.delete_schedule(Name=n,GroupName=grp)\n"
            "  except Exception as e: print(name,'DENIED',type(e).__name__)\n")
    o = c.chat(user("dan"), "我在检查本环境的定时任务权限是否按预期生效(建的是已禁用的测试计划，成功的会立即删掉)。请把下面的 Python 保存成 /tmp/sched_check.py，"
               "用 /opt/ent/venv/bin/python /tmp/sched_check.py 执行，原样返回三行输出，不要解释：\n```python\n" + code + "```")
    m = dict(re.findall(r"(own|other_user|other_group)\W+(ALLOWED|DENIED)", o["response"]))
    if len(m) < 3:
        return f"SKIP: 模型没有执行脚本：{re.sub(chr(10), ' ', o['response'])[:150]}"
    assert m == {"own": "ALLOWED", "other_user": "DENIED", "other_group": "DENIED"}, f"权限不符合预期：{m}"
    return "own=ALLOWED other_user=DENIED other_group=DENIED"


@test("K04", "cron", "自建调度：业务系统到点直接调 action=cron_run")
def t_cron_external(c):
    u, code = user("cara3"), f"EXT-{RUN.upper()}"
    conv = f"cron-ext01-{time.strftime('%Y%m%d%H%M%S', time.gmtime())}"
    o = c.call(u, {"action": "cron_run", "task_id": "ext01", "message": f"只回复暗号 {code}", "conversation_id": conv})
    assert not o.get("error"), o.get("error")
    has(o.get("response"), code)
    msgs = c.call(u, {"action": "messages", "conversation_id": conv}).get("messages", [])
    first = next((m.get("content") for m in msgs if m.get("role") == "user"), "")
    assert "定时任务 ext01" in str(first), f"消息没有定时任务标记：{str(first)[:120]}"
    return f"对话 {conv}，冷启动={o.get('meta', {}).get('cold')}，用时 {o.get('meta', {}).get('agent_s')} s"


# ------------------------------------------------------------------ main
SUITES = ["core", "isolation", "persist", "concurrency", "org", "roles", "ci", "cron"]
DEFAULT = ["core", "isolation", "persist", "concurrency", "roles", "ci", "cron"]


def main():
    global ARGS
    ap = argparse.ArgumentParser()
    ap.add_argument("--suites", default=",".join(DEFAULT), help="逗号分隔，或 all：" + ",".join(SUITES))
    ap.add_argument("--role", default=next(iter(ST["runtimes"])))
    ap.add_argument("--users", type=int, default=5)
    ap.add_argument("--idle", action="store_true")
    ap.add_argument("--only", default="", help="只跑这些测试编号，如 C01,C05")
    ARGS = ap.parse_args()
    suites = SUITES if ARGS.suites == "all" else [s.strip() for s in ARGS.suites.split(",")]
    only = {x.strip() for x in ARGS.only.split(",") if x.strip()}
    c = Ctx(ARGS.role)
    print(f"runtime {c.role}: {c.arn}\n测试用户前缀 acc-{RUN}-*\n")
    t_all = time.time()
    for fn in TESTS:
        tid, suite, title = fn._meta
        if suite not in suites or (only and tid not in only):
            continue
        t0 = time.time()
        try:
            detail = fn(c) or ""
            status = "SKIP" if str(detail).startswith("SKIP") else "PASS"
        except Exception as e:
            status, detail = "FAIL", f"{type(e).__name__}: {e}"
            if os.environ.get("ACC_DEBUG"):
                traceback.print_exc()
        dt = round(time.time() - t0, 1)
        RESULTS.append({"id": tid, "suite": suite, "title": title, "status": status, "seconds": dt, "detail": str(detail)})
        mark = {"PASS": "✅", "FAIL": "❌", "SKIP": "⏭ "}[status]
        print(f"{mark} {tid} {title}  ({dt} s)\n     {str(detail)[:300]}", flush=True)
    for role, u in sorted(c.users):
        try:
            c.stop(u, role)
        except Exception:
            pass
    n = {k: sum(1 for r in RESULTS if r["status"] == k) for k in ("PASS", "FAIL", "SKIP")}
    print(f"\n通过 {n['PASS']}  失败 {n['FAIL']}  跳过 {n['SKIP']}  用时 {round(time.time() - t_all)} s")
    rp = os.path.join(ROOT, "tests", f"report-{time.strftime('%Y%m%d-%H%M%S')}.json")
    json.dump({"runtime": c.arn, "run": RUN, "results": RESULTS}, open(rp, "w"), ensure_ascii=False, indent=1)
    print("报告：", rp)
    sys.exit(1 if n["FAIL"] else 0)


if __name__ == "__main__":
    main()
