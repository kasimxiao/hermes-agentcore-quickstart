"""定时任务执行器：EventBridge Scheduler 到点 → 本 Lambda → InvokeAgentRuntime(该用户固定的 runtimeSessionId)。

不信任 Scheduler 传来的 Input：
  - 只从 schedule ARN 解析：岗位 = 调度组名 <PREFIX>-<岗位>(执行角色只能在本岗位的组里建)，
    用户 sid = 计划名前缀(执行角色只能建 ${aws:AgentCoreRuntimeSourceSid}-* 名字)
  - 再 GetSchedule 回读真实配置：Target 必须指向本函数，prompt 取自 schedule 本身
  - runtimeUserId = sid，与业务后端的调用方式一致
执行结果：用户历史里多一个对话 cron-<任务ID>-<UTC 时间>；另写 s3://<桶>/users/<sid>/cron-output/<任务ID>/<对话ID>.json。
一次性任务(at 表达式)执行完删除对应的计划。"""
import datetime as dt, json, os, re, time
import boto3
from botocore.config import Config

PREFIX = os.environ["PREFIX"]
RUNTIMES = json.loads(os.environ.get("RUNTIMES") or "{}")       # {"岗位": "runtime ARN"}
BUCKET = os.environ["BUCKET"]
ARN_RE = re.compile(r"^arn:aws:scheduler:[a-z0-9-]+:\d{12}:schedule/" + re.escape(PREFIX)
                    + r"-([a-z][a-z0-9-]*)/(u-[0-9a-f]{40})-([0-9a-f]{8})$")


def handler(event, context):
    t0 = time.time()
    arn = str(event.get("schedule_arn", ""))
    m = ARN_RE.match(arn)
    if not m:
        print("reject: bad schedule arn", arn); return {"error": "bad schedule arn"}
    role, sid, task = m.groups()
    if role not in RUNTIMES:
        print("reject: unknown role", role, list(RUNTIMES)); return {"error": "unknown role"}
    sch = boto3.client("scheduler")
    group, name = f"{PREFIX}-{role}", f"{sid}-{task}"
    g = sch.get_schedule(GroupName=group, Name=name)
    if g["Target"]["Arn"].split(":")[6:7] != [context.function_name]:
        print("reject: target mismatch", g["Target"]["Arn"]); return {"error": "target mismatch"}
    prompt = json.loads(g["Target"]["Input"]).get("prompt", "")
    sched_t = event.get("scheduled_time", "")
    try:
        delay = round((dt.datetime.now(dt.timezone.utc) - dt.datetime.fromisoformat(sched_t.replace("Z", "+00:00"))).total_seconds(), 1)
    except Exception:
        delay = None
    conv = f"cron-{task}-{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%d%H%M%S')}"
    ac = boto3.client("bedrock-agentcore", config=Config(read_timeout=900, connect_timeout=10, retries={"max_attempts": 2}))
    t1 = time.time()
    try:
        r = ac.invoke_agent_runtime(agentRuntimeArn=RUNTIMES[role], runtimeSessionId=sid, runtimeUserId=sid,
                                    payload=json.dumps({"action": "cron_run", "task_id": task, "message": prompt,
                                                        "conversation_id": conv}).encode())
        out = json.loads(b"".join(r["response"]))
    except Exception as e:
        out = {"error": repr(e)[:500]}
    rec = {"task_id": task, "role": role, "sid": sid, "conversation_id": conv, "prompt": prompt,
           "expression": g.get("ScheduleExpression"), "scheduled_time": sched_t, "trigger_delay_s": delay,
           "invoke_s": round(time.time() - t1, 2), "total_s": round(time.time() - t0, 2),
           "response": out.get("response"), "files": out.get("files"), "error": out.get("error"),
           "finished_at": dt.datetime.now(dt.timezone.utc).isoformat()}
    boto3.client("s3").put_object(Bucket=BUCKET, Key=f"users/{sid}/cron-output/{task}/{conv}.json",
                                  Body=json.dumps(rec, ensure_ascii=False, indent=1).encode(), ContentType="application/json")
    if str(g.get("ScheduleExpression", "")).startswith("at(") and not out.get("error"):
        try:
            sch.delete_schedule(GroupName=group, Name=name)          # 一次性任务执行完就删
        except Exception as e:
            print("delete one-shot schedule failed", repr(e)[:200])
    print(json.dumps({k: rec[k] for k in ("task_id", "role", "conversation_id", "trigger_delay_s", "invoke_s", "error")}))
    # 出错不抛异常：Scheduler 异步调用 Lambda，抛异常会被自动重试，同一任务可能执行多次；错误已记在 cron-output 里
    return {"ok": not out.get("error"), "conversation_id": conv}
