#!/usr/bin/env python3
"""测试客户端：直接调 AgentCore Runtime(InvokeAgentRuntime)，模拟业务后端(BFF)的调用方式。
读 infra/state.json 取 runtime ARN、桶名。用户名 → 固定 runtimeSessionId(同一个人永远进同一个 microVM)。

用法(在项目根目录)：
  python client/hermes_client.py alice chat "你好，介绍一下你自己"            # 新对话(返回 conversation_id)
  python client/hermes_client.py alice chat "接着上面说" -c <conversation_id>   # 同一对话继续
  python client/hermes_client.py alice stream "写一首关于海的短诗"              # 流式输出
  python client/hermes_client.py alice chat "总结这个文件" -a ./报告.pdf        # 带附件
  python client/hermes_client.py alice sessions                                 # 历史对话列表
  python client/hermes_client.py alice messages <conversation_id>               # 某个对话的消息
  python client/hermes_client.py alice inventory                                # 当前 VM 加载的 skill / MCP / 计时
  python client/hermes_client.py alice download <S3 key> [本地目录]             # 下载生成文件(回复里的 files[].key)
  python client/hermes_client.py alice delete <conversation_id> [...]           # 删除历史对话
  python client/hermes_client.py alice stop                                     # 停止该用户的 microVM(下次调用从备份恢复)
  python client/hermes_client.py alice tasks                                    # 该用户的定时任务 + 最近的执行结果
  python client/hermes_client.py alice task-delete <task_id>                    # 删除一个定时任务(业务后台代用户删)
  python client/hermes_client.py alice cron-run "每日汇总…" [--task t1]         # 模拟自建调度系统到点调用(action=cron_run)
通用参数：--role <岗位>(默认 state.json 里第一个)  --raw(打印完整 JSON，含 meta 计时)
调用方凭证需要：bedrock-agentcore:InvokeAgentRuntime / InvokeAgentRuntimeForUser / StopRuntimeSession(见 infra/iam/app-policy.json)；附件/下载需要 s3:PutObject/GetObject 本桶 users/*；
tasks/task-delete 需要 scheduler:ListSchedules/GetSchedule/DeleteSchedule + 读 users/*/cron-output/(app-policy.json 里 *Optional 的几条)"""
import argparse, hashlib, json, os, sys, time, uuid
import boto3
from botocore.config import Config

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_sp = os.path.join(ROOT, "infra", "state.json")
if not os.path.isfile(_sp):
    sys.exit("找不到 infra/state.json：先运行 python infra/deploy.py 完成部署")
ST = json.load(open(_sp))
if not ST.get("runtimes"):
    sys.exit("state.json 里还没有 runtime：运行 python infra/deploy.py(或 deploy.py runtime)")
S = boto3.Session(region_name=ST["region"])


def sid_of(user):
    """业务侧"已验证的用户身份" → runtimeSessionId。真实系统里用 IdP 的稳定 ID(如 iss|sub)；长度必须 ≥ 33"""
    return "u-" + hashlib.sha256(user.encode()).hexdigest()[:40]


def client(timeout=900):
    return S.client("bedrock-agentcore", config=Config(read_timeout=timeout, connect_timeout=10, retries={"max_attempts": 3}))


def invoke(arn, sid, payload):
    r = client().invoke_agent_runtime(agentRuntimeArn=arn, runtimeSessionId=sid, runtimeUserId=sid,
                                      payload=json.dumps(payload).encode())
    return json.loads(b"".join(r["response"]))


def sse(raw):
    rd = getattr(raw, "read1", None) or (lambda n: raw.read(1))
    buf = b""
    while True:
        chunk = rd(65536)
        if not chunk:
            break
        buf += chunk.replace(b"\r\n", b"\n")
        while b"\n\n" in buf:
            frame, buf = buf.split(b"\n\n", 1)
            ev, data = "message", []
            for line in frame.decode("utf-8", "replace").split("\n"):
                if line.startswith("event:"):
                    ev = line[6:].strip()
                elif line.startswith("data:"):
                    data.append(line[5:].lstrip())
            if data:
                try:
                    yield ev, json.loads("\n".join(data))
                except ValueError:
                    pass


def upload(sid, path):
    key = f"users/{sid}/inbox/{uuid.uuid4().hex}/{os.path.basename(path)}"
    S.client("s3").upload_file(path, ST["bucket"], key)
    return {"key": key}


def sched_group(role):
    g = (ST.get("scheduler") or {}).get("groups", {}).get(role)
    if not g:
        sys.exit("未部署定时任务(config.env SCHEDULED_TASKS=enabled 后重跑 deploy.py runtime)")
    return g


def list_tasks(role, sid):
    """该用户在该岗位下的定时任务(计划名 = <sid>-<任务ID>)"""
    sch, g, out = S.client("scheduler"), sched_group(role), []
    for pg in sch.get_paginator("list_schedules").paginate(GroupName=g, NamePrefix=sid + "-"):
        for x in pg["Schedules"]:
            d = sch.get_schedule(GroupName=g, Name=x["Name"])
            out.append({"task_id": x["Name"].rsplit("-", 1)[1], "expression": d["ScheduleExpression"],
                        "timezone": d.get("ScheduleExpressionTimezone"), "state": d["State"],
                        "description": d.get("Description"), "prompt": json.loads(d["Target"]["Input"]).get("prompt")})
    return out


def task_results(sid, task_id="", n=10):
    """最近 n 条执行结果(Runner 写的 users/<sid>/cron-output/<任务ID>/<对话ID>.json)"""
    s3, keys = S.client("s3"), []
    for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=ST["bucket"], Prefix=f"users/{sid}/cron-output/{task_id}"):
        keys += pg.get("Contents", [])
    keys = sorted(keys, key=lambda x: x["LastModified"], reverse=True)[:n]
    return [json.loads(s3.get_object(Bucket=ST["bucket"], Key=k["Key"])["Body"].read()) for k in keys]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("user")
    ap.add_argument("cmd", choices=["chat", "stream", "sessions", "messages", "inventory", "download", "delete", "stop", "backup",
                                       "tasks", "task-delete", "cron-run"])
    ap.add_argument("args", nargs="*")
    ap.add_argument("-c", "--conversation")
    ap.add_argument("-a", "--attach", action="append", default=[])
    ap.add_argument("--role", default=next(iter(ST["runtimes"])))
    ap.add_argument("--raw", action="store_true")
    ap.add_argument("--task", default="manual", help="cron-run 的任务 ID(字母数字，写进对话 ID)")
    a = ap.parse_args()
    if a.cmd in ("chat", "stream", "messages", "download", "delete", "task-delete", "cron-run") and not a.args:
        ap.error(f"{a.cmd} 需要参数(消息 / conversation_id / S3 key)")
    if a.role not in ST.get("runtimes", {}):
        sys.exit(f"没有岗位 {a.role} 的 runtime。已部署：{list(ST.get('runtimes', {}))}")
    # sid 始终带岗位：同一个人在不同岗位是不同 VM、不同备份目录；从一开始就带，以后加岗位时已有用户的 sid 不变(见 docs/04)
    arn = ST["runtimes"][a.role]["arn"]
    sid = sid_of(f"{a.role}|{a.user}")
    t0 = time.time()
    if a.cmd in ("chat", "stream"):
        p = {"action": "chat", "message": " ".join(a.args)}
        if a.conversation:
            p["conversation_id"] = a.conversation
        if a.attach:
            p["attachments"] = [upload(sid, f) for f in a.attach]
        if a.cmd == "chat":
            out = invoke(arn, sid, p)
            if a.raw:
                print(json.dumps(out, ensure_ascii=False, indent=1))
            else:
                print(out.get("response") or out.get("error"))
                for f in out.get("files") or []:
                    print("📎", f.get("name"), f.get("key") or f.get("error"))
                m = out.get("meta", {})
                print(f"\n[conversation_id={out.get('conversation_id')}  冷启动={m.get('cold')}  agent {m.get('agent_s')} s  "
                      f"往返 {round(time.time() - t0, 2)} s]")
            return
        r = client().invoke_agent_runtime(agentRuntimeArn=arn, runtimeSessionId=sid, runtimeUserId=sid,
                                          accept="text/event-stream, application/json",
                                          payload=json.dumps(dict(p, stream=True)).encode())
        first = None
        for ev, d in sse(r["response"]._raw_stream):
            if a.raw:
                print(ev, json.dumps(d, ensure_ascii=False)); continue
            if ev == "status":
                print(f"[{d.get('phase')}]", file=sys.stderr)
            elif ev == "tool":
                print(f"\n[工具] {json.dumps(d, ensure_ascii=False)[:200]}", file=sys.stderr)
            elif ev == "delta":
                first = first or round(time.time() - t0, 2)
                print(d.get("text", ""), end="", flush=True)
            elif ev == "done":
                for f in d.get("files") or []:
                    print("\n📎", f.get("name"), f.get("key") or f.get("error"))
                print(f"\n[conversation_id={d.get('conversation_id')}  首字 {first} s  总计 {round(time.time() - t0, 2)} s]")
            elif ev == "error":
                print("\n[错误]", d)
        return
    if a.cmd == "sessions":
        out = invoke(arn, sid, {"action": "list_sessions"})
    elif a.cmd == "messages":
        out = invoke(arn, sid, {"action": "messages", "conversation_id": a.args[0]})
    elif a.cmd == "inventory":
        out = invoke(arn, sid, {"action": "inventory"})
    elif a.cmd == "backup":
        out = invoke(arn, sid, {"action": "backup"})
    elif a.cmd == "delete":
        out = invoke(arn, sid, {"action": "delete_sessions", "ids": a.args})
    elif a.cmd == "download":
        key, d = a.args[0], (a.args[1] if len(a.args) > 1 else ".")
        if not key.startswith(f"users/{sid}/outbox/"):
            sys.exit("只能下载本用户 outbox 下的文件")
        dst = os.path.join(d, os.path.basename(key))
        S.client("s3").download_file(ST["bucket"], key, dst)
        print("saved", dst); return
    elif a.cmd == "cron-run":
        # 自建调度时，业务的调度系统到点就这样调用：对话 ID 自己定(建议 cron-<任务ID>-<UTC 时间>)，结果自己存
        conv = f"cron-{a.task}-{time.strftime('%Y%m%d%H%M%S', time.gmtime())}"
        out = invoke(arn, sid, {"action": "cron_run", "task_id": a.task, "message": " ".join(a.args), "conversation_id": conv})
    elif a.cmd == "tasks":
        res = [{k: x.get(k) for k in ("task_id", "conversation_id", "scheduled_time", "trigger_delay_s", "invoke_s", "error")}
               | {"response": (x.get("response") or "")[:200]} for x in task_results(sid)]
        out = {"tasks": list_tasks(a.role, sid), "recent_runs": res}
    elif a.cmd == "task-delete":
        S.client("scheduler").delete_schedule(GroupName=sched_group(a.role), Name=f"{sid}-{a.args[0]}")
        out = {"deleted": a.args[0]}
    elif a.cmd == "stop":
        out = client().stop_runtime_session(agentRuntimeArn=arn, runtimeSessionId=sid)
        out = {k: v for k, v in out.items() if k != "ResponseMetadata"}
    print(json.dumps({"user": a.user, "sid": sid, **out}, ensure_ascii=False, indent=1, default=str))


if __name__ == "__main__":
    main()
