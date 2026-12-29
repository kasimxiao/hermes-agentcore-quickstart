#!/usr/bin/env python3
"""部署前预检(只读，不创建任何资源，约 10~30 秒)：python infra/check.py

检查：
  1. 本机：Python / boto3 版本，config.env 能读、必填项齐全
  2. AWS：凭证可用，区域里能访问 AgentCore
  3. 你的 Hermes 镜像(不用 Docker，直接读镜像仓库)：能拉到、有 linux/arm64、入口/用户/环境变量
  4. 模型：Bedrock 时调一次模型；custom(OpenAI 兼容)时用 MODEL_SECRET 里的 key 调一次，并确认支持工具调用
  5. 密钥：MODEL_SECRET / ORG_SECRET 能读、内容是 JSON
镜像里面的检查(hermes 命令在 PATH 上、支持 --no-supervise、有 s6 /init)要运行镜像才能做：
  构建时 adapter/selfcheck.sh 会自动检查，失败则构建失败；本机有 Docker 时也可以用 --docker 先在本机跑一遍。
有 FAIL 时退出码为 1。"""
import base64, json, os, re, subprocess, sys, urllib.error, urllib.request

sys.argv, ARGS = sys.argv[:1], sys.argv[1:]
RES = []


def out(level, item, detail=""):
    RES.append(level)
    mark = {"OK": "✅", "WARN": "⚠️ ", "FAIL": "❌", "SKIP": "⏭ "}[level]
    print(f"{mark} {item}" + (f"：{detail}" if detail else ""), flush=True)


# ---------------------------------------------------------------- 1. 本机与配置
print("== 1. 本机与配置")
UV_HINT = ("。CloudShell / Amazon Linux 2023 自带 3.9，可以这样装 3.12：python3 -m pip install --user uv && "
           "~/.local/bin/uv venv --python 3.12 ~/hqs-venv && . ~/hqs-venv/bin/activate && uv pip install -U boto3 pyyaml")
out("OK" if sys.version_info >= (3, 10) else "FAIL", "Python", sys.version.split()[0] + ("" if sys.version_info >= (3, 10) else
    "，需要 3.10+(boto3 1.45 起不再支持 3.9)" + UV_HINT))
try:
    import boto3, botocore
    v = tuple(int(x) for x in boto3.__version__.split(".")[:2])
    out("OK" if v >= (1, 45) else "FAIL", "boto3", boto3.__version__ + ("" if v >= (1, 45) else ("，需要 >= 1.45：pip install -U boto3" if sys.version_info >= (3, 10) else "，Python 3.9 装不到 1.45，先换 Python")))
except ImportError:
    out("FAIL", "boto3", "未安装：pip install -U boto3 pyyaml"); sys.exit(1)
try:
    import yaml  # noqa
    out("OK", "pyyaml")
except ImportError:
    out("FAIL", "pyyaml", "未安装：pip install pyyaml")

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
try:
    import deploy as D                      # 只读：deploy.py 顶层只解析配置、建客户端，不创建资源
except SystemExit as e:
    out("FAIL", "config.env", str(e)); sys.exit(1)
except Exception as e:
    out("FAIL", "AWS 凭证", f"{type(e).__name__}: {e}"); sys.exit(1)
CFG, R = D.CFG, D.R
out("OK", "config.env", f"REGION={R} PREFIX={D.P} ROLES={','.join(D.ROLES)} MODEL_PROVIDER={CFG['MODEL_PROVIDER']} "
    f"TERMINAL_BACKEND={CFG['TERMINAL_BACKEND']} SCHEDULED_TASKS={CFG['SCHEDULED_TASKS']}")

# ---------------------------------------------------------------- 2. AWS
print("\n== 2. AWS 凭证与区域")
arn = D.S.client("sts").get_caller_identity()["Arn"]
out("OK", "凭证", re.sub(r"\d{12}", "<ACCOUNT>", arn))
try:
    D.ac.list_agent_runtimes(maxResults=1)
    out("OK", "AgentCore", f"{R} 可访问")
except Exception as e:
    out("FAIL", "AgentCore", f"{R}：{type(e).__name__} {str(e)[:150]}(区域不支持或没有权限)")
BK = D.BUCKET.replace(D.ACCT, "<ACCOUNT>")
try:
    D.s3.head_bucket(Bucket=D.BUCKET)
    out("OK" if CFG.get("BUCKET") else "WARN", "S3 桶", f"{BK} 已存在" + ("" if CFG.get("BUCKET") else "(重复部署时正常；否则是名字被占用)"))
except botocore.exceptions.ClientError as e:
    code = e.response["Error"]["Code"]
    if code in ("404", "NoSuchBucket"):
        out("OK", "S3 桶", f"{BK} 不存在，部署时创建")
    else:
        out("FAIL" if CFG.get("BUCKET") else "WARN", "S3 桶", f"{BK}：{code}" + ("(桶名被其他账号占用，改 PREFIX)" if code == "403" else ""))

# ---------------------------------------------------------------- 3. 镜像
print("\n== 3. Hermes 镜像(读镜像仓库，不需要 Docker)")
IMG = CFG["HERMES_IMAGE"]
ACC = ", ".join(["application/vnd.oci.image.index.v1+json", "application/vnd.docker.distribution.manifest.list.v2+json",
                 "application/vnd.oci.image.manifest.v1+json", "application/vnd.docker.distribution.manifest.v2+json"])


def parse(ref):
    name, _, digest = ref.partition("@")
    host, rest = (name.split("/", 1) if "/" in name and ("." in name.split("/")[0] or ":" in name.split("/")[0]
                                                      or name.split("/")[0] == "localhost") else ("registry-1.docker.io", name))
    if host == "docker.io":
        host = "registry-1.docker.io"
    repo, tag = (rest.rsplit(":", 1) if ":" in rest.split("/")[-1] else (rest, "latest"))
    if host == "registry-1.docker.io" and "/" not in repo:
        repo = "library/" + repo
    return host, repo, digest or tag


def http(url, hdr, token=None):
    h = dict(hdr, **({"Authorization": f"Bearer {token}"} if token else {}))
    with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=30) as r:
        return r.read(), r.headers


def registry_get(host, repo, path, accept):
    """匿名拉取(Docker Hub / ghcr / public.ecr.aws / quay 等)：401 时按 WWW-Authenticate 取匿名 token"""
    url = f"https://{host}/v2/{repo}/{path}"
    try:
        return http(url, {"Accept": accept})
    except urllib.error.HTTPError as e:
        wa = e.headers.get("WWW-Authenticate", "")
        if e.code != 401 or not wa.lower().startswith("bearer"):
            raise
        kv = dict(re.findall(r'(\w+)="([^"]*)"', wa))
        q = f"{kv['realm']}?service={kv.get('service', '')}&scope=repository:{repo}:pull"
        tok = json.loads(urllib.request.urlopen(q, timeout=30).read())
        return http(url, {"Accept": accept}, tok.get("token") or tok.get("access_token"))


def ecr_get(m, ref, kind):
    """私有 ECR：用当前凭证读 manifest / config(跨账号时需要对方仓库策略放行)"""
    acct, region, repo = m.group(1), m.group(2), m.group(3)
    e = D.S.client("ecr", region_name=region)
    if kind == "manifest":
        ids = [{"imageDigest": ref}] if ref.startswith("sha256:") else [{"imageTag": ref}]
        r = e.batch_get_image(registryId=acct, repositoryName=repo, imageIds=ids, acceptedMediaTypes=ACC.split(", "))
        if not r["images"]:
            raise RuntimeError(f"找不到 {repo}:{ref}：{r.get('failures')}")
        return r["images"][0]["imageManifest"].encode()
    url = e.get_download_url_for_layer(registryId=acct, repositoryName=repo, layerDigest=ref)["downloadUrl"]
    return urllib.request.urlopen(url, timeout=60).read()


ecr_m = re.match(r"^(\d{12})\.dkr\.ecr\.([a-z0-9-]+)\.amazonaws\.com/([^:@]+)[:@]?(.*)$", IMG)
try:
    if ecr_m:
        ref = ecr_m.group(4).lstrip(":") or "latest"
        if "@" in IMG:
            ref = IMG.split("@", 1)[1]
        get_manifest = lambda r: ecr_get(ecr_m, r, "manifest")
        get_blob = lambda d: ecr_get(ecr_m, d, "blob")
        where = "ECR" + ("(其他账号)" if ecr_m.group(1) != D.ACCT else "")
    else:
        host, repo, ref = parse(IMG)
        get_manifest = lambda r: registry_get(host, repo, f"manifests/{r}", ACC)[0]
        get_blob = lambda d: registry_get(host, repo, f"blobs/{d}", "*/*")[0]
        where = host
    man = json.loads(get_manifest(ref))
    plats = []
    if "manifests" in man:                       # 多架构镜像
        plats = [f"{x['platform']['os']}/{x['platform']['architecture']}" for x in man["manifests"]
                 if x.get("platform") and x["platform"].get("os") != "unknown"]
        arm = next((x for x in man["manifests"] if x.get("platform", {}).get("architecture") == "arm64"
                    and x["platform"].get("os") == "linux"), None)
        if not arm:
            out("FAIL", "镜像架构", f"{IMG} 只有 {plats}，AgentCore Runtime 只支持 linux/arm64(用 docker buildx --platform linux/arm64 重建)")
            raise StopIteration
        man = json.loads(get_manifest(arm["digest"]))
    conf = json.loads(get_blob(man["config"]["digest"]))
    archi = f"{conf.get('os')}/{conf.get('architecture')}"
    out("OK", "镜像可拉取", f"{IMG}({where})")
    if conf.get("architecture") != "arm64":
        out("FAIL", "镜像架构", f"{archi}，AgentCore Runtime 只支持 linux/arm64")
    else:
        out("OK", "镜像架构", archi + (f"(多架构：{', '.join(plats)})" if plats else ""))
    cc = conf.get("config") or {}
    size = sum(x.get("size", 0) for x in man.get("layers", []))
    env = {e.split("=", 1)[0]: e.split("=", 1)[1] for e in cc.get("Env") or [] if "=" in e}
    out("OK", "镜像配置", f"Entrypoint={cc.get('Entrypoint')} Cmd={cc.get('Cmd')} User={cc.get('User') or 'root'} "
        f"HERMES_HOME={env.get('HERMES_HOME', '(未设置)')} 压缩后约 {size / 2**30:.1f} GB")
    if not cc.get("Entrypoint"):
        out("WARN", "镜像入口", "没有 ENTRYPOINT：适配层会以镜像默认用户直接运行，确认它能写 HERMES_HOME(见 docs/02)")
    if size > 6 * 2**30:
        out("WARN", "镜像大小", "压缩后超过 6 GB，冷启动拉取和快照会变慢")
except StopIteration:
    pass
except botocore.exceptions.ClientError as e:
    code = e.response["Error"]["Code"]
    if code == "AccessDeniedException":
        out("WARN", "镜像可拉取", f"{IMG}：当前身份无权读这个 ECR 仓库，跳过(构建用的 CodeBuild 角色有读权限；想预检就用有 ecr:BatchGetImage 的身份再跑)")
    else:
        out("FAIL", "镜像可拉取", f"{IMG}：{code} {e.response['Error']['Message'][:200]}；确认仓库/tag 存在")
except Exception as e:
    hint = "私有仓库：先推到本账号 ECR(docs/02)" if not ecr_m else "确认仓库/tag 存在、当前凭证能读(跨账号还要对方仓库策略放行)"
    out("FAIL", "镜像可拉取", f"{IMG}：{type(e).__name__} {str(e)[:200]}；{hint}")

if "--docker" in ARGS:
    sh = ('echo "ARCH=$(uname -m)"; echo "HERMES=$(command -v hermes)"; echo "VER=$(hermes --version 2>/dev/null | head -1)"; '
          'hermes gateway run --help 2>/dev/null | grep -q -- --no-supervise && echo NS_OK; '
          '[ -x /init ] && echo S6_OK; id hermes >/dev/null 2>&1 && echo USER_OK; true')
    try:
        print("   本机 docker 拉取并运行镜像(首次需下载，约 1~3 分钟)…", flush=True)
        r = subprocess.run(["docker", "run", "--rm", "--platform", "linux/arm64", "--entrypoint", "sh", IMG, "-c", sh],
                           capture_output=True, text=True, timeout=900)
        o = r.stdout
        kv = dict(l.split("=", 1) for l in o.splitlines() if "=" in l)
        if r.returncode != 0 or "ARCH" not in kv:
            ls = r.stderr.strip().splitlines() or ["无输出"]
            err = next((l for l in ls if "rror" in l), ls[-1])[:200]
            out("WARN", "镜像内检查", f"docker 运行失败：{err}" + ("；ECR 镜像先 aws ecr get-login-password | docker login" if ecr_m else "")
                + "。构建时 selfcheck 会做同样的检查")
        else:
            out("OK" if kv["ARCH"] == "aarch64" else "FAIL", "镜像内：架构", kv["ARCH"])
            out("OK" if kv.get("HERMES") else "FAIL", "镜像内：hermes 命令在 PATH 上", (kv.get("HERMES") or "找不到") + (f"，{kv['VER']}" if kv.get("VER") else ""))
            out("OK" if "NS_OK" in o else "FAIL", "镜像内：hermes gateway run 支持 --no-supervise", "" if "NS_OK" in o else "适配层用它在前台拉起网关")
            out("OK" if "S6_OK" in o else "WARN", "镜像内：s6 入口 /init", "" if "S6_OK" in o else "没有：确认 ENTRYPOINT 会把 CMD 以 hermes 用户运行")
            out("OK" if "USER_OK" in o else "WARN", "镜像内：hermes 用户", "" if "USER_OK" in o else "没有：会以镜像默认用户运行")
    except FileNotFoundError:
        out("SKIP", "镜像内检查", "本机没有 docker；构建时 selfcheck 会做同样的检查")
    except Exception as e:
        out("WARN", "镜像内检查", f"{type(e).__name__} {str(e)[:150]}")
else:
    out("SKIP", "镜像内检查(hermes 命令、--no-supervise、/init)", "构建时自动检查；本机有 Docker 可加 --docker 先跑")

# ---------------------------------------------------------------- 4/5. 密钥与模型
print("\n== 4. 密钥与模型")
sm = D.S.client("secretsmanager")
sec = {}
for k in ("ORG_SECRET", "MODEL_SECRET"):
    if not CFG.get(k):
        continue
    try:
        d = json.loads(sm.get_secret_value(SecretId=CFG[k])["SecretString"])
        bad = [x for x in d if not re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", x)]
        out("WARN" if bad else "OK", k, f"{CFG[k]} 变量 {sorted(d)}" + (f"；这些名字不是大写环境变量名，会被忽略：{bad}" if bad else ""))
        sec.update(d)
    except botocore.exceptions.ClientError as e:
        code = e.response["Error"]["Code"]
        lvl = "WARN" if code == "AccessDeniedException" else "FAIL"
        out(lvl, k, f"{CFG[k]}：{code}" + ("(当前身份无权读，部署后执行角色能读；想预检模型就用能读它的身份再跑)" if lvl == "WARN" else ""))
    except ValueError:
        out("FAIL", k, f"{CFG[k]} 不是 JSON，格式应为 {{\"变量名\": \"值\"}}")

prov, model = CFG["MODEL_PROVIDER"], CFG["MODEL"]
if prov == "bedrock":
    try:
        r = D.S.client("bedrock-runtime").converse(modelId=model, messages=[{"role": "user", "content": [{"text": "只回复 OK"}]}],
                                                    inferenceConfig={"maxTokens": 16})
        out("OK", "模型(Bedrock)", f"{model} 可调用：{r['output']['message']['content'][0].get('text', '')[:20]!r}")
    except botocore.exceptions.ClientError as e:
        code, msg = e.response["Error"]["Code"], e.response["Error"]["Message"]
        if code == "AccessDeniedException" and "not authorized to perform" in msg:
            out("WARN", "模型(Bedrock)", "当前身份无权调用模型，跳过(部署后执行角色会有该模型的权限)")
        else:
            out("FAIL", "模型(Bedrock)", f"{model}：{code} {msg[:200]}(模型没开通、区域不支持或 ID 写错)")
elif prov == "custom":
    key = sec.get("MODEL_API_KEY")
    if not key:
        out("SKIP" if CFG.get("MODEL_SECRET") else "WARN", "模型(custom)", "拿不到 MODEL_API_KEY，跳过调用测试")
    else:
        url = CFG["MODEL_BASE_URL"].rstrip("/") + "/chat/completions"
        body = {"model": model, "max_tokens": 200, "messages": [{"role": "user", "content": "北京天气如何？请调用工具查询"}],
                "tools": [{"type": "function", "function": {"name": "get_weather", "description": "查询天气",
                           "parameters": {"type": "object", "properties": {"city": {"type": "string"}}, "required": ["city"]}}}]}
        try:
            req = urllib.request.Request(url, json.dumps(body).encode(), {"Content-Type": "application/json", "Authorization": f"Bearer {key}"})
            d = json.loads(urllib.request.urlopen(req, timeout=90).read())
            ch = d["choices"][0]
            if ch["message"].get("tool_calls"):
                out("OK", "模型(custom)", f"{url} 模型 {model} 可调用，支持工具调用")
            else:
                out("WARN", "模型(custom)", f"能调用，但这次没有发起工具调用(finish_reason={ch.get('finish_reason')})；Hermes 依赖工具调用，请确认端点支持 tools")
        except urllib.error.HTTPError as e:
            out("FAIL", "模型(custom)", f"{url}：HTTP {e.code} {e.read()[:200]!r}")
        except Exception as e:
            out("FAIL", "模型(custom)", f"{url}：{type(e).__name__} {str(e)[:200]}")
else:
    out("SKIP", f"模型({prov})", "这个供应商不做调用测试；部署后用测试客户端对话确认" + ("" if sec else "，并确认 MODEL_SECRET 里有它要的 key"))

n = {k: RES.count(k) for k in ("OK", "WARN", "FAIL", "SKIP")}
print(f"\n通过 {n['OK']}  警告 {n['WARN']}  失败 {n['FAIL']}  跳过 {n['SKIP']}")
print("可以开始部署：python infra/deploy.py" if not n["FAIL"] else "先处理失败项再部署")
sys.exit(1 if n["FAIL"] else 0)
