#!/usr/bin/env python3
"""删除 deploy.py 创建的全部资源(只按 config.env 的 PREFIX 找，不碰其他资源)。
默认只列出将删除的资源；确认后加 --yes 执行。S3 桶里有用户数据，默认保留，加 --delete-bucket 才删。"""
import json, os, sys, time
sys.argv, ARGS = sys.argv[:1], sys.argv[1:]
from deploy import CFG, P, R, ACCT, BUCKET, REPO, ROLES, RT_NAME, S, find_runtime, STATE_FILE

YES, DEL_BUCKET = "--yes" in ARGS, "--delete-bucket" in ARGS
if DEL_BUCKET and CFG.get("BUCKET"):
    sys.exit(f"config.env 里指定了已有的桶 BUCKET={BUCKET}，不会删除它；请自己处理桶里 org/、users/ 前缀下的数据")
ac, iam, cb, ecr, s3, lam, sch = (S.client(n) for n in ("bedrock-agentcore-control", "iam", "codebuild", "ecr", "s3", "lambda", "scheduler"))
def pages(fn, key, **kw):
    tok = None
    while True:
        r = fn(maxResults=100, **kw, **({"nextToken": tok} if tok else {}))
        yield from r.get(key, [])
        tok = r.get("nextToken")
        if not tok:
            return


plan = []
PU = P.replace("-", "_") + "_"
# 按名字前缀找 runtime(包括已经从 ROLES 里去掉的岗位)
for x in pages(ac.list_agent_runtimes, "agentRuntimes"):
    if x.get("agentRuntimeName", "").startswith(PU) and x.get("agentRuntimeName") != PU + "ci" and x.get("status") not in ("DELETING", "DELETED"):
        plan.append(("runtime", x["agentRuntimeId"]))
ci = next((i for i in pages(ac.list_code_interpreters, "codeInterpreterSummaries")
           if i.get("name") == f"{PU}ci" and i.get("status") not in ("DELETED", "DELETING")), None)
if ci:
    plan.append(("code-interpreter", ci["codeInterpreterId"]))
rt_roles = sorted({f"{P}-rt-{x}" for x in ROLES} | {x["RoleName"] for pg in iam.get_paginator("list_roles").paginate()
                                                   for x in pg["Roles"] if x["RoleName"].startswith(f"{P}-rt-")})
# 定时任务：计划组 <P>-<岗位>(删组会连同组里所有用户的计划一起删) + Runner Lambda
for g in sch.get_paginator("list_schedule_groups").paginate(NamePrefix=f"{P}-"):
    for x in g["ScheduleGroups"]:
        if x.get("State") != "DELETING":
            plan.append(("schedule-group", x["Name"]))
try:
    lam.get_function(FunctionName=f"{P}-cron-runner"); plan.append(("lambda", f"{P}-cron-runner"))
except lam.exceptions.ResourceNotFoundException:
    pass
for r in rt_roles + [f"{P}-ci-exec", f"{P}-codebuild", f"{P}-cron-runner", f"{P}-scheduler"]:
    try:
        iam.get_role(RoleName=r); plan.append(("iam-role", r))
    except iam.exceptions.NoSuchEntityException:
        pass
if cb.batch_get_projects(names=[f"{P}-build"])["projects"]:
    plan.append(("codebuild", f"{P}-build"))
try:
    ecr.describe_repositories(repositoryNames=[REPO]); plan.append(("ecr", REPO))
except ecr.exceptions.RepositoryNotFoundException:
    pass
plan.append(("s3-bucket", BUCKET + ("" if DEL_BUCKET else "(保留：含用户数据，加 --delete-bucket 才删)")))
print(f"account {ACCT} region {R} prefix {P}，将删除：")
for k, v in plan:
    print(f"  {k:18} {v}")
if not YES:
    sys.exit("未执行。确认无误后加 --yes")
for k, v in plan:
    if k == "runtime":
        ac.delete_agent_runtime(agentRuntimeId=v)
    elif k == "code-interpreter":
        # 有活动的沙箱会话时不能删：先逐个停掉
        dp = S.client("bedrock-agentcore")
        for _ in range(3):
            ss = dp.list_code_interpreter_sessions(codeInterpreterIdentifier=v, status="READY", maxResults=100).get("items", [])
            if not ss:
                break
            for x in ss:
                try:
                    dp.stop_code_interpreter_session(codeInterpreterIdentifier=v, sessionId=x["sessionId"])
                except Exception as e:
                    print("  stop session", x["sessionId"], repr(e)[:120])
            time.sleep(5)
        for i in range(12):
            try:
                ac.delete_code_interpreter(codeInterpreterId=v); break
            except ac.exceptions.ConflictException:
                time.sleep(10)
    elif k == "iam-role":
        for pn in iam.list_role_policies(RoleName=v)["PolicyNames"]:
            iam.delete_role_policy(RoleName=v, PolicyName=pn)
        for ap in iam.list_attached_role_policies(RoleName=v)["AttachedPolicies"]:
            iam.detach_role_policy(RoleName=v, PolicyArn=ap["PolicyArn"])
        iam.delete_role(RoleName=v)
    elif k == "schedule-group":
        sch.delete_schedule_group(Name=v)
    elif k == "lambda":
        lam.delete_function(FunctionName=v)
    elif k == "codebuild":
        cb.delete_project(name=v)
    elif k == "ecr":
        ecr.delete_repository(repositoryName=v, force=True)
    elif k == "s3-bucket":
        if not DEL_BUCKET:
            print("kept", k, BUCKET); continue
        b = S.resource("s3").Bucket(BUCKET)
        b.object_versions.delete(); b.delete()
    print("deleted", k, v)
if os.path.exists(STATE_FILE):
    os.rename(STATE_FILE, STATE_FILE + ".deleted")
print("完成")
