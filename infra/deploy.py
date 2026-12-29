#!/usr/bin/env python3
"""Hermes Agent on AgentCore Runtime V2 —— 一键部署(幂等，可重复执行)。

读取 infra/config.env，按顺序创建/更新：
  base     S3 桶(企业内容 org/ + 用户数据 users/)、ECR 仓库、上传 org-content/
  build    CodeBuild(ARM)在客户镜像上叠加适配层并推到 ECR
  ci       (可选，TERMINAL_BACKEND=agentcore_ci)Code Interpreter + 沙箱执行角色(只有 Deny)
  runtime  每个岗位一个执行角色 + 一个 AgentCore Runtime V2(挂载 S3、会话存储)，桶策略
用法：
  python infra/deploy.py            全部
  python infra/deploy.py build      只重建镜像(随后需再跑 runtime 让 runtime 换新镜像)
  python infra/deploy.py runtime    只更新 IAM / runtime(所有岗位，每个已有 runtime 都会生成新版本)
  python infra/deploy.py runtime hr 只建/更新列出的岗位(新增岗位时用，不动其他岗位)
  python infra/deploy.py org        只发布 org-content/ 到 S3(镜像同步：S3 上本地没有的会被删掉)
  python infra/deploy.py base | ci  只建桶/ECR | 只建 Code Interpreter
结果写入 infra/state.json(client/hermes_client.py 读取)。只创建/更新名字带 PREFIX 的资源。
需要 boto3 >= 1.45(filesystemConfigurations / s3BucketMount)。"""
import io, json, os, re, sys, time, zipfile
import boto3

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)


def load_cfg():
    path = os.path.join(HERE, "config.env")
    if not os.path.exists(path):
        sys.exit("缺少 infra/config.env：cp infra/config.env.example infra/config.env 后按注释填写")
    cfg = {}
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            cfg[k.strip()] = v.split(" #")[0].strip().strip('"').strip("'")
    for k, v in os.environ.items():           # 环境变量优先
        if k in cfg:
            cfg[k] = v
    need = ["REGION", "PREFIX", "HERMES_IMAGE", "MODEL"]
    miss = [k for k in need if not cfg.get(k)]
    if miss:
        sys.exit(f"config.env 缺少：{miss}")
    if not re.fullmatch(r"[a-z][a-z0-9-]{2,20}", cfg["PREFIX"]):
        sys.exit("PREFIX 只能用小写字母、数字、-，3~21 个字符，字母开头")
    cfg.setdefault("ROLES", "default")
    cfg.setdefault("IMAGE_TAG", "v1")
    cfg.setdefault("TERMINAL_BACKEND", "local")
    cfg.setdefault("CI_NETWORK", "SANDBOX")
    cfg.setdefault("PERSONAL_MCP", "disabled")
    cfg.setdefault("PERSONAL_MCP_DOMAINS", "")
    cfg.setdefault("IDLE_TIMEOUT", "900")
    cfg.setdefault("MAX_LIFETIME", "28800")
    cfg.setdefault("MODEL_PROVIDER", "bedrock")
    cfg.setdefault("MODEL_BASE_URL", "")
    cfg.setdefault("MODEL_SECRET", "")
    cfg.setdefault("ORG_SECRET", "")
    cfg.setdefault("SCHEDULED_TASKS", "enabled")
    cfg.setdefault("SCHEDULE_TIMEZONE", "Asia/Shanghai")
    cfg.setdefault("SCHEDULE_MAX_PER_USER", "20")
    cfg.setdefault("MODEL_CONTEXT_LENGTH", "")
    cfg.setdefault("IMAGE_SKILLS", "")
    for k in list(cfg) + ["BUCKET", "RUNTIME_EXTRA_ENV"]:     # 环境变量优先(含未写进 config.env 的可选项)
        if k in os.environ:
            cfg[k] = os.environ[k]
    if cfg["SCHEDULED_TASKS"] not in ("enabled", "disabled"):
        sys.exit("SCHEDULED_TASKS 只能是 enabled / disabled")
    bad = [x for x in cfg["ROLES"].split(",") if x.strip() and not re.fullmatch(r"[a-z][a-z0-9-]{0,20}", x.strip())]
    if bad:
        sys.exit(f"ROLES 里的岗位名只能用小写字母、数字、-，字母开头：{bad}")
    if cfg["MODEL_PROVIDER"] == "custom" and not cfg["MODEL_BASE_URL"]:
        sys.exit("MODEL_PROVIDER=custom 需要填 MODEL_BASE_URL")
    if cfg["MODEL_PROVIDER"] != "bedrock" and not cfg["MODEL_SECRET"]:
        print("提示：MODEL_PROVIDER 不是 bedrock 且没填 MODEL_SECRET，模型 API key 需要你在镜像/配置覆盖里自行提供")
    return cfg


CFG = load_cfg()
R, P = CFG["REGION"], CFG["PREFIX"]
S = boto3.Session(region_name=R)
ACCT = S.client("sts").get_caller_identity()["Account"]
BUCKET = CFG.get("BUCKET") or f"{P}-{ACCT}-{R}"
REPO = P
ROLES = [x.strip() for x in CFG["ROLES"].split(",") if x.strip()]
_bm = re.match(r"^(\d{12})\.dkr\.ecr\.([a-z0-9-]+)\.amazonaws\.com/([^:@]+)", CFG["HERMES_IMAGE"])
if _bm and _bm.group(1) == ACCT and _bm.group(2) == R and _bm.group(3) == REPO:
    sys.exit(f"HERMES_IMAGE 的 ECR 仓库不能叫 {REPO}(和 PREFIX 同名)：那是部署脚本放适配后镜像的仓库，cleanup.py 会删它。"
             f"把你的镜像推到另一个仓库(如 {P}-hermes)，或换一个 PREFIX")
RT_NAME = lambda role: f"{P.replace('-', '_')}_{role.replace('-', '_')}"
SECRET_PREFIX = f"{P}/users"
SID = "${aws:AgentCoreRuntimeSourceSid}"
B = f"arn:aws:s3:::{BUCKET}"
TAGS = {"Project": P}
STATE_FILE = os.path.join(HERE, "state.json")
c = lambda n: S.client(n)
iam, s3, ecr, cb, ac = c("iam"), c("s3"), c("ecr"), c("codebuild"), c("bedrock-agentcore-control")
SCHED_ON = CFG["SCHEDULED_TASKS"] == "enabled"
RUNNER = f"{P}-cron-runner"                     # Lambda 函数名 + 它的执行角色名
SCHED_ROLE = f"{P}-scheduler"                   # Scheduler 调 Lambda 用的角色
SCHED_GROUP = lambda role: f"{P}-{role}"        # 每个岗位一个计划组
AC_TRUST = {"Version": "2012-10-17", "Statement": [{
    "Effect": "Allow", "Principal": {"Service": "bedrock-agentcore.amazonaws.com"}, "Action": "sts:AssumeRole",
    "Condition": {"StringEquals": {"aws:SourceAccount": ACCT}, "ArnLike": {"aws:SourceArn": f"arn:aws:bedrock-agentcore:{R}:{ACCT}:*"}}}]}


def state(**kw):
    d = json.load(open(STATE_FILE)) if os.path.exists(STATE_FILE) else {}
    d.update(kw)
    json.dump(d, open(STATE_FILE, "w"), indent=1, ensure_ascii=False)
    return d


def wait(fn, ok, bad=(), every=5, timeout=1800, label=""):
    t0 = time.time()
    while True:
        v = fn()
        if v in ok:
            return v
        if v in bad:
            raise RuntimeError(f"{label}: {v}")
        if time.time() - t0 > timeout:
            raise TimeoutError(f"{label}: still {v}")
        time.sleep(every)


def ensure_role(name, trust, policy, desc=""):
    try:
        arn = iam.get_role(RoleName=name)["Role"]["Arn"]
        iam.update_assume_role_policy(RoleName=name, PolicyDocument=json.dumps(trust))
    except iam.exceptions.NoSuchEntityException:
        arn = iam.create_role(RoleName=name, AssumeRolePolicyDocument=json.dumps(trust), Description=desc[:1000],
                              Tags=[{"Key": k, "Value": v} for k, v in TAGS.items()])["Role"]["Arn"]
        print("created role", name)
    iam.put_role_policy(RoleName=name, PolicyName=f"{P}-inline", PolicyDocument=json.dumps(policy))
    os.makedirs(os.path.join(HERE, "policies"), exist_ok=True)
    json.dump(policy, open(os.path.join(HERE, "policies", f"{name}.json"), "w"), indent=1)
    return arn


def svc_trust(svc):
    return {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": {"Service": svc}, "Action": "sts:AssumeRole",
                                                    "Condition": {"StringEquals": {"aws:SourceAccount": ACCT}}}]}


# ------------------------------------------------------------------ base
def base():
    try:
        s3.head_bucket(Bucket=BUCKET)
    except Exception:
        kw = {} if R == "us-east-1" else {"CreateBucketConfiguration": {"LocationConstraint": R}}
        s3.create_bucket(Bucket=BUCKET, **kw)
        print("created bucket", BUCKET)
    s3.put_public_access_block(Bucket=BUCKET, PublicAccessBlockConfiguration={
        "BlockPublicAcls": True, "IgnorePublicAcls": True, "BlockPublicPolicy": True, "RestrictPublicBuckets": True})
    s3.put_bucket_encryption(Bucket=BUCKET, ServerSideEncryptionConfiguration={
        "Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}]})
    s3.put_bucket_versioning(Bucket=BUCKET, VersioningConfiguration={"Status": "Enabled"})   # 用户备份可回滚
    s3.put_bucket_tagging(Bucket=BUCKET, Tagging={"TagSet": [{"Key": k, "Value": v} for k, v in TAGS.items()]})
    try:
        ecr.describe_repositories(repositoryNames=[REPO])
    except ecr.exceptions.RepositoryNotFoundException:
        ecr.create_repository(repositoryName=REPO, imageScanningConfiguration={"scanOnPush": True},
                              tags=[{"Key": k, "Value": v} for k, v in TAGS.items()])
        print("created ecr", REPO)
    publish_org()
    state(region=R, account=ACCT, prefix=P, bucket=BUCKET, ecr=f"{ACCT}.dkr.ecr.{R}.amazonaws.com/{REPO}")


def publish_org():
    """org-content/ → s3://<桶>/org/(企业 skill、mcp.yaml、hermes-config.yaml)，新会话生效"""
    base_dir = os.path.join(ROOT, "org-content")
    n, keep = 0, set()
    for root, dirs, files in os.walk(base_dir):
        for f in files:
            if f.startswith(".") or f.endswith(".example"):
                continue
            full = os.path.join(root, f)
            key = "org/" + os.path.relpath(full, base_dir).replace(os.sep, "/")
            s3.upload_file(full, BUCKET, key)
            keep.add(key); n += 1
    # 镜像同步：本地已删除的 skill / 配置，S3 上也删掉(以 org-content/ 为准)
    gone = [o["Key"] for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="org/")
            for o in pg.get("Contents", []) if o["Key"] not in keep]
    for i in range(0, len(gone), 1000):
        s3.delete_objects(Bucket=BUCKET, Delete={"Objects": [{"Key": k} for k in gone[i:i + 1000]], "Quiet": True})
    print(f"published {n} org files → s3://{BUCKET}/org/" + (f"，删除 {len(gone)} 个本地已不存在的文件" if gone else ""))
    for k in gone[:20]:
        print("  - deleted", k)


# ------------------------------------------------------------------ build
BUILDSPEC = """version: 0.2
env:
  shell: bash
phases:
  pre_build:
    commands:
      - aws ecr get-login-password --region $REGION | docker login -u AWS --password-stdin $ECR_HOST
      # 客户镜像在 ECR(本账号或已授权的跨账号仓库)时登录它所在的仓库
      - BASE_HOST=${BASE%%/*}; if echo "$BASE_HOST" | grep -q '\\.dkr\\.ecr\\.'; then BR=$(echo $BASE_HOST | cut -d. -f4); aws ecr get-login-password --region $BR | docker login -u AWS --password-stdin $BASE_HOST; fi
  build:
    commands:
      - cd $CODEBUILD_SRC_DIR
      - docker pull -q --platform linux/arm64 $BASE
      - docker build --progress=plain --platform linux/arm64 --build-arg BASE=$BASE -t $ECR_HOST/$REPO:$TAG . 2>&1 | tail -80; test ${PIPESTATUS[0]} -eq 0
      - docker push -q $ECR_HOST/$REPO:$TAG
      - docker image inspect -f '{{.Size}}' $BASE $ECR_HOST/$REPO:$TAG
      - docker images --digests | grep $REPO
"""


def base_image_repo_arn():
    m = re.match(r"^(\d{12})\.dkr\.ecr\.([a-z0-9-]+)\.amazonaws\.com/([^:@]+)", CFG["HERMES_IMAGE"])
    return [f"arn:aws:ecr:{m.group(2)}:{m.group(1)}:repository/{m.group(3)}"] if m and m.group(1) != ACCT else []


def build():
    name = f"{P}-build"
    role = ensure_role(f"{P}-codebuild", svc_trust("codebuild.amazonaws.com"), {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
         "Resource": f"arn:aws:logs:{R}:{ACCT}:log-group:/aws/codebuild/{name}*"},
        {"Effect": "Allow", "Action": ["s3:GetObject", "s3:GetObjectVersion"], "Resource": f"{B}/build/*"},
        {"Effect": "Allow", "Action": ["s3:GetBucketLocation", "s3:GetBucketAcl"], "Resource": B},
        {"Effect": "Allow", "Action": "ecr:GetAuthorizationToken", "Resource": "*"},
        # 拉客户镜像(本账号 ECR，或 HERMES_IMAGE 指向的其他账号 ECR 仓库——对方仓库策略也要放行本角色)+ 推结果镜像
        {"Effect": "Allow", "Action": ["ecr:BatchCheckLayerAvailability", "ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer"],
         "Resource": [f"arn:aws:ecr:*:{ACCT}:repository/*"] + base_image_repo_arn()},
        {"Effect": "Allow", "Action": ["ecr:InitiateLayerUpload", "ecr:UploadLayerPart", "ecr:CompleteLayerUpload", "ecr:PutImage"],
         "Resource": f"arn:aws:ecr:{R}:{ACCT}:repository/{REPO}"}]}, "Hermes adapter image build")
    if not cb.batch_get_projects(names=[name])["projects"]:
        for _ in range(12):
            try:
                cb.create_project(name=name, source={"type": "S3", "location": f"{BUCKET}/build/src.zip", "buildspec": BUILDSPEC},
                                  artifacts={"type": "NO_ARTIFACTS"}, serviceRole=role, timeoutInMinutes=60,
                                  tags=[{"key": k, "value": v} for k, v in TAGS.items()],
                                  environment={"type": "ARM_CONTAINER", "image": "aws/codebuild/amazonlinux-aarch64-standard:3.0",
                                               "computeType": "BUILD_GENERAL1_LARGE", "privilegedMode": True})
                print("created codebuild", name)
                break
            except cb.exceptions.InvalidInputException:
                time.sleep(8)               # 新角色传播
        else:
            sys.exit("创建 CodeBuild 项目失败(角色一直不可用)，稍后重跑 python infra/deploy.py build")
    buf = io.BytesIO()
    src = os.path.join(ROOT, "adapter")
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        for root, dirs, files in os.walk(src):
            dirs[:] = [d for d in dirs if d != "__pycache__"]
            for f in files:
                if f.startswith("._") or f == ".DS_Store" or f.endswith(".pyc"):
                    continue
                full = os.path.join(root, f)
                zi = zipfile.ZipInfo(os.path.relpath(full, src).replace(os.sep, "/"))
                zi.external_attr = (os.stat(full).st_mode & 0o777) << 16
                zi.compress_type = zipfile.ZIP_DEFLATED
                z.writestr(zi, open(full, "rb").read())
    tag = CFG["IMAGE_TAG"]
    key = f"build/src-{tag}.zip"
    s3.put_object(Bucket=BUCKET, Key=key, Body=buf.getvalue())
    ecr_host = f"{ACCT}.dkr.ecr.{R}.amazonaws.com"
    env = [{"name": k, "value": v, "type": "PLAINTEXT"} for k, v in
           {"REGION": R, "ECR_HOST": ecr_host, "REPO": REPO, "TAG": tag, "BASE": CFG["HERMES_IMAGE"]}.items()]
    b = cb.start_build(projectName=name, sourceTypeOverride="S3", sourceLocationOverride=f"{BUCKET}/{key}",
                       buildspecOverride=BUILDSPEC, environmentVariablesOverride=env)["build"]
    print("codebuild", b["id"], "(日志：CloudWatch /aws/codebuild/" + name + ")", flush=True)
    st = wait(lambda: cb.batch_get_builds(ids=[b["id"]])["builds"][0]["buildStatus"], ["SUCCEEDED"],
              ["FAILED", "FAULT", "STOPPED", "TIMED_OUT"], every=15, timeout=3600, label="codebuild")
    image = f"{ecr_host}/{REPO}:{tag}"
    print("image", image, st)
    state(image=image)
    return image


# ------------------------------------------------------------------ Code Interpreter(可选)
def code_interpreter():
    if CFG["TERMINAL_BACKEND"] != "agentcore_ci":
        return None
    role = ensure_role(f"{P}-ci-exec", AC_TRUST, {"Version": "2012-10-17", "Statement": [
        {"Sid": "DenyData", "Effect": "Deny", "Action": ["s3:*", "s3express:*", "s3tables:*", "secretsmanager:*", "ssm:*", "kms:*",
                                                          "dynamodb:*", "bedrock:*", "bedrock-agentcore:*", "iam:*", "sts:AssumeRole"],
         "Resource": "*"}]}, "Code Interpreter sandbox role: no data access")
    name = f"{P.replace('-', '_')}_ci"
    x = None
    tok = None
    while True:
        r = ac.list_code_interpreters(maxResults=100, **({"nextToken": tok} if tok else {}))
        x = next((i for i in r["codeInterpreterSummaries"] if i.get("name") == name and i.get("status") not in ("DELETED", "DELETING")), x)
        tok = r.get("nextToken")
        if not tok or x:
            break
    if x is None:
        for _ in range(12):
            try:
                x = ac.create_code_interpreter(name=name, description="Hermes terminal backend (agentcore_ci)", executionRoleArn=role,
                                               networkConfiguration={"networkMode": CFG["CI_NETWORK"]}, tags=TAGS)
                break
            except ac.exceptions.ValidationException as e:
                if "role" not in str(e).lower() and "assume" not in str(e).lower():
                    raise
                time.sleep(10)
        print("created code interpreter", name, CFG["CI_NETWORK"])
    cid = x["codeInterpreterId"]
    wait(lambda: ac.get_code_interpreter(codeInterpreterId=cid)["status"], ["READY"], ["CREATE_FAILED", "FAILED"], label=name)
    arn = ac.get_code_interpreter(codeInterpreterId=cid)["codeInterpreterArn"]
    state(code_interpreter={"id": cid, "arn": arn, "network": CFG["CI_NETWORK"]})
    return {"id": cid, "arn": arn}


# ------------------------------------------------------------------ runtime
def model_resources():
    m = CFG["MODEL"]
    base_id = re.sub(r"^(global|us|eu|apac|jp|au)\.", "", m)
    return [f"arn:aws:bedrock:*:{ACCT}:inference-profile/{m}", f"arn:aws:bedrock:*::foundation-model/{base_id}*"]


def secret_arn(m):
    return m if m.startswith("arn:") else f"arn:aws:secretsmanager:{R}:{ACCT}:secret:{m}-*"


# ------------------------------------------------------------------ 定时任务(可选，SCHEDULED_TASKS=enabled)
def scheduler_base(runtime_arns):
    """Runner Lambda + 它的角色 + Scheduler 角色 + 每岗位一个计划组。runtime_arns 写进 Runner 的环境变量"""
    lam, sch = c("lambda"), c("scheduler")
    rarn = ensure_role(RUNNER, svc_trust("lambda.amazonaws.com"), {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
         "Resource": f"arn:aws:logs:{R}:{ACCT}:log-group:/aws/lambda/{RUNNER}:*"},
        {"Effect": "Allow", "Action": ["bedrock-agentcore:InvokeAgentRuntime", "bedrock-agentcore:InvokeAgentRuntimeForUser"],
         "Resource": [f"arn:aws:bedrock-agentcore:{R}:{ACCT}:runtime/{P.replace('-', '_')}_*"]},
        {"Effect": "Allow", "Action": ["scheduler:GetSchedule", "scheduler:DeleteSchedule"],
         "Resource": f"arn:aws:scheduler:{R}:{ACCT}:schedule/{P}-*/*"},
        {"Effect": "Allow", "Action": "s3:PutObject", "Resource": f"{B}/users/*/cron-output/*"}]}, "Hermes scheduled-task runner")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.write(os.path.join(HERE, "lambda", "cron_runner.py"), "cron_runner.py")
    env = {"Variables": {"PREFIX": P, "BUCKET": BUCKET, "RUNTIMES": json.dumps(runtime_arns)}}
    try:
        fn = lam.get_function(FunctionName=RUNNER)["Configuration"]["FunctionArn"]
        lam.update_function_code(FunctionName=RUNNER, ZipFile=buf.getvalue())
        lam.get_waiter("function_updated_v2").wait(FunctionName=RUNNER)
        lam.update_function_configuration(FunctionName=RUNNER, Environment=env)
        lam.get_waiter("function_updated_v2").wait(FunctionName=RUNNER)
    except lam.exceptions.ResourceNotFoundException:
        for _ in range(12):
            try:
                fn = lam.create_function(FunctionName=RUNNER, Runtime="python3.13", Handler="cron_runner.handler", Role=rarn,
                                         Timeout=900, MemorySize=256, Code={"ZipFile": buf.getvalue()}, Architectures=["arm64"],
                                         Environment=env, Tags=TAGS)["FunctionArn"]
                print("created lambda", RUNNER)
                break
            except lam.exceptions.InvalidParameterValueException:
                time.sleep(8)               # 新角色传播
        else:
            sys.exit(f"创建 Lambda {RUNNER} 失败(角色一直不可用)，稍后重跑")
        lam.get_waiter("function_active_v2").wait(FunctionName=RUNNER)
    # Scheduler 异步调 Lambda：关掉 Lambda 自己的异步重试(超时/崩溃时同一任务不会被再执行 2 次)
    lam.put_function_event_invoke_config(FunctionName=RUNNER, MaximumRetryAttempts=0, MaximumEventAgeInSeconds=3600)
    sarn = ensure_role(SCHED_ROLE, svc_trust("scheduler.amazonaws.com"), {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": "lambda:InvokeFunction", "Resource": [fn, fn + ":*"]}]}, "Scheduler -> Hermes runner")
    for role in ROLES:
        try:
            sch.get_schedule_group(Name=SCHED_GROUP(role))
        except sch.exceptions.ResourceNotFoundException:
            sch.create_schedule_group(Name=SCHED_GROUP(role), Tags=[{"Key": k, "Value": v} for k, v in TAGS.items()])
            print("created schedule group", SCHED_GROUP(role))
    state(scheduler={"runner": fn, "role": sarn, "groups": {r_: SCHED_GROUP(r_) for r_ in ROLES}, "timezone": CFG["SCHEDULE_TIMEZONE"]})
    return {"runner": fn, "role": sarn}


def runtime_role(role, ci, sched=None):
    org = ["org/common", "org/common/", "org/common/*", f"org/roles/{role}", f"org/roles/{role}/", f"org/roles/{role}/*"]
    stmts = [
        {"Sid": "EcrPull", "Effect": "Allow", "Action": ["ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer"],
         "Resource": f"arn:aws:ecr:{R}:{ACCT}:repository/{REPO}"},
        {"Sid": "EcrAuth", "Effect": "Allow", "Action": "ecr:GetAuthorizationToken", "Resource": "*"},
        {"Sid": "Logs", "Effect": "Allow", "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents",
                                                       "logs:DescribeLogStreams", "logs:DescribeLogGroups"],
         "Resource": f"arn:aws:logs:{R}:{ACCT}:log-group:/aws/bedrock-agentcore/runtimes/*"},
        {"Sid": "Telemetry", "Effect": "Allow", "Action": ["cloudwatch:PutMetricData", "xray:PutTraceSegments", "xray:PutTelemetryRecords"], "Resource": "*"},
        # 企业内容：只读，且只有公共 + 本岗位前缀
        {"Sid": "OrgList", "Effect": "Allow", "Action": "s3:ListBucket", "Resource": B, "Condition": {"StringLike": {"s3:prefix": org}}},
        {"Sid": "OrgRead", "Effect": "Allow", "Action": "s3:GetObject", "Resource": [f"{B}/org/common/*", f"{B}/org/roles/{role}/*"]},
        # 用户数据：只能读写本会话(= 本用户)的前缀。${aws:AgentCoreRuntimeSourceSid} 由平台按 runtimeSessionId 填入
        {"Sid": "UserList", "Effect": "Allow", "Action": "s3:ListBucket", "Resource": B,
         "Condition": {"StringLike": {"s3:prefix": [f"users/{SID}", f"users/{SID}/*"]}}},
        {"Sid": "UserRW", "Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
         "Resource": f"{B}/users/{SID}/*"},
        {"Sid": "UserSecret", "Effect": "Allow", "Action": "secretsmanager:GetSecretValue",
         "Resource": f"arn:aws:secretsmanager:{R}:{ACCT}:secret:{SECRET_PREFIX}/{SID}/*"},
    ]
    if CFG["MODEL_PROVIDER"] == "bedrock":        # 只有用 Bedrock 时才给模型权限
        stmts += [{"Sid": "Model", "Effect": "Allow", "Action": ["bedrock:InvokeModel", "bedrock:InvokeModelWithResponseStream", "bedrock:Converse", "bedrock:ConverseStream"],
                   "Resource": model_resources()},
                  {"Sid": "ModelRead", "Effect": "Allow", "Action": ["bedrock:ListFoundationModels", "bedrock:ListInferenceProfiles", "bedrock:GetInferenceProfile"], "Resource": "*"}]
    sec = [secret_arn(CFG[k]) for k in ("MODEL_SECRET", "ORG_SECRET") if CFG[k]]
    if sec:                                       # 模型 API key / 企业共用变量：只读这几个密钥
        stmts.append({"Sid": "OrgModelSecret", "Effect": "Allow", "Action": "secretsmanager:GetSecretValue", "Resource": sec})
    if sched:                                     # 定时任务：只能在本岗位的组里、以本会话 sid 为名字前缀建/查/删
        stmts += [{"Sid": "SchedOwn", "Effect": "Allow",
                   "Action": ["scheduler:CreateSchedule", "scheduler:GetSchedule", "scheduler:DeleteSchedule", "scheduler:UpdateSchedule"],
                   "Resource": f"arn:aws:scheduler:{R}:{ACCT}:schedule/{SCHED_GROUP(role)}/{SID}-*"},
                  {"Sid": "SchedList", "Effect": "Allow", "Action": "scheduler:ListSchedules", "Resource": "*"},
                  {"Sid": "PassSchedRole", "Effect": "Allow", "Action": "iam:PassRole", "Resource": sched["role"],
                   "Condition": {"StringEquals": {"iam:PassedToService": "scheduler.amazonaws.com"}}}]
    if ci:
        stmts.append({"Sid": "CodeInterpreter", "Effect": "Allow",
                      "Action": ["bedrock-agentcore:StartCodeInterpreterSession", "bedrock-agentcore:InvokeCodeInterpreter",
                                 "bedrock-agentcore:StopCodeInterpreterSession", "bedrock-agentcore:GetCodeInterpreterSession"],
                      "Resource": ci["arn"]})
    arn = ensure_role(f"{P}-rt-{role}", AC_TRUST, {"Version": "2012-10-17", "Statement": stmts}, f"Hermes runtime role ({role})")
    extra_role_policy(role)
    return arn


def extra_role_policy(role):
    """岗位额外权限：infra/role-policies/common.json(所有岗位) + <岗位>.json，合并成内联策略 <PREFIX>-extra。
    例如 Gateway 类型的企业 MCP 需要 bedrock-agentcore:InvokeGateway。文件里可写 <REGION>/<ACCOUNT>/<PREFIX> 占位符。
    两个文件都没有时删除该内联策略(保持与文件一致)"""
    d = os.path.join(HERE, "role-policies")
    stmts, used = [], []
    for n in ("common", role):
        f = os.path.join(d, f"{n}.json")
        if os.path.isfile(f):
            used.append(f"{n}.json")
            txt = open(f).read().replace("<REGION>", R).replace("<ACCOUNT>", ACCT).replace("<PREFIX>", P)
            doc = json.loads(txt)
            stmts += doc["Statement"] if isinstance(doc.get("Statement"), list) else [doc["Statement"]]
    name, pn = f"{P}-rt-{role}", f"{P}-extra"
    if stmts:
        iam.put_role_policy(RoleName=name, PolicyName=pn, PolicyDocument=json.dumps({"Version": "2012-10-17", "Statement": stmts}))
        print(f"role {name}: 额外权限 {len(stmts)} 条(role-policies/{' + '.join(used)})")
    else:
        try:
            iam.delete_role_policy(RoleName=name, PolicyName=pn)
        except iam.exceptions.NoSuchEntityException:
            pass


def bucket_policy():
    rt = f"arn:aws:iam::{ACCT}:role/{P}-rt-*"
    pol = {"Version": "2012-10-17", "Statement": [
        {"Sid": "DenyInsecureTransport", "Effect": "Deny", "Principal": "*", "Action": "s3:*", "Resource": [B, f"{B}/*"],
         "Condition": {"Bool": {"aws:SecureTransport": "false"}}},
        # 兜底：即使身份策略写宽了，runtime 执行角色(agent 的 shell 能拿到)也只能碰 org/ 与本会话 users/<sid>/
        {"Sid": "RuntimeObjectsOwnPrefixOnly", "Effect": "Deny", "Principal": "*",
         "Action": ["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion", "s3:AbortMultipartUpload"],
         "NotResource": [f"{B}/org/*", f"{B}/users/{SID}/*"], "Condition": {"ArnLike": {"aws:PrincipalArn": rt}}},
        {"Sid": "RuntimeListOwnPrefixOnly", "Effect": "Deny", "Principal": "*", "Action": "s3:ListBucket", "Resource": B,
         "Condition": {"ArnLike": {"aws:PrincipalArn": rt},
                       "StringNotLike": {"s3:prefix": ["org", "org/", "org/*", f"users/{SID}", f"users/{SID}/*"]}}},
        {"Sid": "RuntimeNoOrgWrite", "Effect": "Deny", "Principal": "*", "Action": ["s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion"],
         "Resource": f"{B}/org/*", "Condition": {"ArnLike": {"aws:PrincipalArn": rt}}}]}
    s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(pol))
    json.dump(pol, open(os.path.join(HERE, "policies", "bucket-policy.json"), "w"), indent=1)


def find_runtime(name):
    tok = None
    while True:
        r = ac.list_agent_runtimes(maxResults=100, **({"nextToken": tok} if tok else {}))
        for x in r["agentRuntimes"]:
            if x["agentRuntimeName"] == name:
                return x
        tok = r.get("nextToken")
        if not tok:
            return None


def runtimes(ci, only=None):
    st = state()
    image = st.get("image") or sys.exit("还没有镜像：先跑 python infra/deploy.py build")
    policy = {"mode": CFG["PERSONAL_MCP"]}
    if CFG["PERSONAL_MCP"] == "allowlist":
        policy["domains"] = [d.strip() for d in CFG["PERSONAL_MCP_DOMAINS"].split(",") if d.strip()]
    out = {k: v for k, v in (st.get("runtimes") or {}).items() if k in ROLES} if only else {}
    sched = scheduler_base({k: v["arn"] for k, v in out.items()}) if SCHED_ON else None
    for role in (only or ROLES):
        arn_role = runtime_role(role, ci, sched)
        env = {"AWS_REGION": R, "ENT_ROLE": role, "ENT_MODEL": CFG["MODEL"], "ENT_BUCKET": BUCKET,
               "ENT_SESSION_HOME": "/mnt/home", "ENT_ORG_COMMON": "/mnt/org-common", "ENT_ORG_ROLE": "/mnt/org-role",
               "ENT_SECRET_PREFIX": SECRET_PREFIX, "ENT_PERSONAL_MCP_POLICY": json.dumps(policy),
               "ENT_TERMINAL_BACKEND": CFG["TERMINAL_BACKEND"], "ENT_MODEL_PROVIDER": CFG["MODEL_PROVIDER"]}
        for k in ("MODEL_BASE_URL", "MODEL_SECRET", "ORG_SECRET", "MODEL_CONTEXT_LENGTH", "IMAGE_SKILLS"):
            if CFG[k]:
                env["ENT_" + k] = CFG[k]
        if sched:
            env.update({"ENT_RUNNER_ARN": sched["runner"], "ENT_SCHEDULER_ROLE_ARN": sched["role"],
                        "ENT_SCHED_GROUP": SCHED_GROUP(role), "ENT_SCHED_TZ": CFG["SCHEDULE_TIMEZONE"],
                        "ENT_SCHED_MAX": CFG["SCHEDULE_MAX_PER_USER"]})
        for kv in (CFG.get("RUNTIME_EXTRA_ENV") or "").split(","):     # 额外环境变量(诊断/调优)，如 S6_KILL_GRACETIME=20000
            if "=" in kv:
                k, v = kv.split("=", 1); env[k.strip()] = v.strip()
        if ci:
            env.update({"HERMES_CI_IDENTIFIER": ci["id"], "HERMES_CI_REGION": R, "HERMES_CI_SESSION_TIMEOUT": "3600"})
        fs = [{"sessionStorage": {"mountPath": "/mnt/home"}},
              {"s3BucketMount": {"bucket": BUCKET, "prefix": "org/common/", "mountPath": "/mnt/org-common"}},
              {"s3BucketMount": {"bucket": BUCKET, "prefix": f"org/roles/{role}/", "mountPath": "/mnt/org-role"}}]
        kw = dict(agentRuntimeArtifact={"containerConfiguration": {"containerUri": image}}, roleArn=arn_role,
                  networkConfiguration={"networkMode": "PUBLIC"}, protocolConfiguration={"serverProtocol": "HTTP"},
                  environmentVariables=env, filesystemConfigurations=fs, description=f"Hermes + adapter ({role})",
                  lifecycleConfiguration={"idleRuntimeSessionTimeout": int(CFG["IDLE_TIMEOUT"]), "maxLifetime": int(CFG["MAX_LIFETIME"])})
        name = RT_NAME(role)
        x = find_runtime(name)
        if x is None:
            for i in range(12):
                try:
                    rid = ac.create_agent_runtime(agentRuntimeName=name, platformVersion="V2", tags=TAGS, **kw)["agentRuntimeId"]
                    print("created runtime", name)
                    break
                except ac.exceptions.ValidationException as e:
                    if "role" not in str(e).lower() and "assume" not in str(e).lower():
                        raise
                    time.sleep(10)           # 新执行角色传播
            else:
                sys.exit(f"创建 runtime {name} 失败(执行角色一直不可用)，稍后重跑 python infra/deploy.py runtime")
        else:
            rid = x["agentRuntimeId"]
            ac.update_agent_runtime(agentRuntimeId=rid, **kw)
            print("updated runtime", name, "(新版本：会话存储会被清空，用户数据从 S3 恢复)")
        t0 = time.time()
        wait(lambda: ac.get_agent_runtime(agentRuntimeId=rid)["status"], ["READY"], ["CREATE_FAILED", "UPDATE_FAILED"], every=10, label=name)
        g = ac.get_agent_runtime(agentRuntimeId=rid)
        print(f"{name} READY version {g['agentRuntimeVersion']} ({round(time.time() - t0)} s)")
        out[role] = {"id": rid, "arn": g["agentRuntimeArn"], "version": g["agentRuntimeVersion"], "exec_role": arn_role,
                     "idle_timeout": int(CFG["IDLE_TIMEOUT"])}
    bucket_policy()
    state(runtimes=out, secret_prefix=SECRET_PREFIX)
    if sched:
        scheduler_base({k: v["arn"] for k, v in out.items()})      # 把全部岗位的 runtime ARN 写进 Runner
    else:
        state(scheduler={})          # 方式 B / 不用定时任务：客户端和验收脚本据此跳过内置 Scheduler 相关项
    return out


if __name__ == "__main__":
    from botocore import __version__ as bv
    if tuple(int(x) for x in boto3.__version__.split(".")[:2]) < (1, 45):
        sys.exit(f"需要 boto3 >= 1.45(当前 {boto3.__version__})：pip install -U boto3")
    step = sys.argv[1] if len(sys.argv) > 1 else "all"
    if step not in ("all", "base", "build", "ci", "runtime", "org"):
        sys.exit("用法：python infra/deploy.py [all|base|build|ci|runtime [岗位 ...]|org]")
    only = [x.strip() for x in sys.argv[2:] if x.strip()] if step == "runtime" else None
    if only and [x for x in only if x not in ROLES]:
        sys.exit(f"岗位 {[x for x in only if x not in ROLES]} 不在 config.env 的 ROLES={','.join(ROLES)} 里，先加进去")
    print(f"account {ACCT} region {R} prefix {P} bucket {BUCKET} roles {ROLES} terminal {CFG['TERMINAL_BACKEND']}")
    if step in ("all", "base"):
        base()
    if step in ("all", "build"):
        build()
    if step in ("all", "runtime", "ci"):
        ci = code_interpreter()
        if step != "ci":
            out = runtimes(ci, only)
            print(json.dumps(out, indent=1))
    if step == "org":
        publish_org()
    print("完成。state:", STATE_FILE)
