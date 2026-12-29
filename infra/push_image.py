#!/usr/bin/env python3
"""检查本地的 Hermes 镜像，推到本账号 ECR，并把 ECR 地址写进 config.env。

  python infra/push_image.py <本地镜像> [--tag v1] [--repo 仓库名] [--region 区域] [--set-config] [--force]

例：python infra/push_image.py my-hermes:v1 --region us-east-1            # 还没有 config.env 时，输出 ECR 地址，填进 HERMES_IMAGE
    python infra/push_image.py my-hermes:v2 --set-config                  # 已有 config.env 时，用其中的 REGION/PREFIX，并自动改 HERMES_IMAGE

需要：本机 Docker、boto3，以及能建 ECR 仓库、推镜像的 AWS 凭证(ecr:CreateRepository / DescribeRepositories /
DescribeImages / GetAuthorizationToken / InitiateLayerUpload / UploadLayerPart / CompleteLayerUpload /
BatchCheckLayerAvailability / PutImage / TagResource)。
仓库默认叫 <PREFIX>-hermes，没有 config.env 时叫 hermes-agent(都和部署脚本自己用的 <PREFIX> 仓库分开，cleanup.py 不会删它)，tag 不可覆盖、推送时扫描漏洞。

检查项(和构建时的 adapter/selfcheck.sh 一致，提前在本机发现问题)：
  镜像是 linux/arm64 · hermes 命令在 PATH 上 · 支持 hermes gateway run --no-supervise · s6 入口 /init · hermes 用户
在 x86 机器(如 CloudShell)上跑不了 arm64 镜像时，镜像内检查会跳过，构建时还会再查一次。"""
import argparse, base64, json, os, re, subprocess, sys

try:
    import boto3, botocore
except ImportError:
    sys.exit("缺少 boto3：pip install -U boto3 pyyaml")

HERE = os.path.dirname(os.path.abspath(__file__))
CFG_PATH = os.path.join(HERE, "config.env")
RES = []


def out(level, item, detail=""):
    RES.append(level)
    mark = {"OK": "✅", "WARN": "⚠️ ", "FAIL": "❌", "SKIP": "⏭ "}[level]
    print(f"{mark} {item}" + (f"：{detail}" if detail else ""), flush=True)


def run(cmd, **kw):
    return subprocess.run(cmd, capture_output=True, text=True, **kw)


def read_cfg():
    cfg = {}
    if os.path.exists(CFG_PATH):
        for line in open(CFG_PATH, encoding="utf-8"):
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                cfg[k.strip()] = v.split(" #")[0].strip().strip('"').strip("'")
    return cfg


ap = argparse.ArgumentParser(description="检查本地 Hermes 镜像并推到本账号 ECR")
ap.add_argument("image", help="本地镜像，如 my-hermes:v1(本地没有时会按 linux/arm64 拉取)")
ap.add_argument("--tag", help="推到 ECR 用的 tag，默认沿用本地镜像的 tag")
ap.add_argument("--repo", help="ECR 仓库名，默认 <PREFIX>-hermes")
ap.add_argument("--region", help="默认取 config.env 的 REGION")
ap.add_argument("--set-config", action="store_true", help="把 HERMES_IMAGE 写进 infra/config.env")
ap.add_argument("--force", action="store_true", help="镜像内检查失败也继续推送")
a = ap.parse_args()

cfg = read_cfg()
region = a.region or cfg.get("REGION") or os.environ.get("AWS_REGION") or boto3.Session().region_name
if not region:
    sys.exit("不知道推到哪个区域：先填 infra/config.env 的 REGION，或加 --region")
prefix = cfg.get("PREFIX", "")
repo = a.repo or (f"{prefix}-hermes" if prefix else "hermes-agent")
if prefix and repo == prefix:
    sys.exit(f"仓库名不能和 PREFIX 相同({prefix})：那是部署脚本放适配后镜像的仓库，cleanup.py 会删它")
if not re.fullmatch(r"[a-z0-9]+(?:[._-][a-z0-9]+)*(?:/[a-z0-9]+(?:[._-][a-z0-9]+)*)*", repo):
    sys.exit(f"仓库名不合法：{repo}")
last = a.image.rsplit("/", 1)[-1]
tag = a.tag or (last.split(":", 1)[1] if ":" in last and "@" not in last else "latest")
if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}", tag):
    sys.exit(f"tag 不合法：{tag}")

# ---------------------------------------------------------------- 1. 本地镜像
print(f"== 1. 本地镜像 {a.image}")
r = run(["docker", "version", "--format", "{{.Server.Arch}}"])
if r.returncode:
    sys.exit(f"❌ docker 不可用：{(r.stderr.strip().splitlines() or ['无输出'])[-1]}")
host_arch = r.stdout.strip()
r = run(["docker", "image", "inspect", a.image])
if r.returncode:
    print(f"   本地没有这个镜像，按 linux/arm64 拉取…", flush=True)
    p = subprocess.run(["docker", "pull", "--platform", "linux/arm64", a.image])
    if p.returncode:
        sys.exit("❌ 拉取失败")
    r = run(["docker", "image", "inspect", a.image])
info = json.loads(r.stdout)[0]
arch = f"{info.get('Os')}/{info.get('Architecture')}"
if info.get("Architecture") != "arm64":
    out("FAIL", "镜像架构", f"{arch}，AgentCore Runtime 只支持 linux/arm64。重建：docker buildx build --platform linux/arm64 -t {a.image} .")
    sys.exit(1)
out("OK", "镜像架构", arch)
cc = info.get("Config") or {}
env = {e.split("=", 1)[0]: e.split("=", 1)[1] for e in cc.get("Env") or [] if "=" in e}
out("OK", "镜像配置", f"Entrypoint={cc.get('Entrypoint')} Cmd={cc.get('Cmd')} User={cc.get('User') or 'root'} "
    f"HERMES_HOME={env.get('HERMES_HOME', '(未设置)')} 大小约 {info.get('Size', 0) / 2**30:.1f} GB")
if not cc.get("Entrypoint"):
    out("WARN", "镜像入口", "没有 ENTRYPOINT：适配层会以镜像默认用户直接运行，确认它能写 HERMES_HOME(见 docs/02)")

sh = ('echo "ARCH=$(uname -m)"; echo "HERMES=$(command -v hermes)"; echo "VER=$(hermes --version 2>/dev/null | head -1)"; '
      'hermes gateway run --help 2>/dev/null | grep -q -- --no-supervise && echo NS_OK; '
      '[ -x /init ] && echo S6_OK; id hermes >/dev/null 2>&1 && echo USER_OK; true')
r = run(["docker", "run", "--rm", "--platform", "linux/arm64", "--entrypoint", "sh", a.image, "-c", sh], timeout=600)
kv = dict(l.split("=", 1) for l in r.stdout.splitlines() if "=" in l)
if r.returncode or "ARCH" not in kv:
    err = r.stderr.strip().splitlines() or ["无输出"]
    err = next((l for l in err if "rror" in l), err[-1])[:200]
    why = f"本机是 {host_arch}，没有 arm64 模拟(QEMU)" if host_arch != "arm64" else "运行失败"
    out("SKIP", "镜像内检查", f"{why}：{err}。构建时 selfcheck 会再检查一次"
        + ("；想在本机查：docker run --privileged --rm tonistiigi/binfmt --install arm64" if host_arch != "arm64" else ""))
else:
    out("OK" if kv.get("HERMES") else "FAIL", "hermes 命令在 PATH 上", (kv.get("HERMES") or "找不到") + (f"，{kv['VER']}" if kv.get("VER") else ""))
    out("OK" if "NS_OK" in r.stdout else "FAIL", "hermes gateway run 支持 --no-supervise", "" if "NS_OK" in r.stdout else "适配层用它在前台拉起网关")
    out("OK" if "S6_OK" in r.stdout else "WARN", "s6 入口 /init", "" if "S6_OK" in r.stdout else "没有：确认 ENTRYPOINT 会把 CMD 以 hermes 用户运行")
    out("OK" if "USER_OK" in r.stdout else "WARN", "hermes 用户", "" if "USER_OK" in r.stdout else "没有：会以镜像默认用户运行")
if "FAIL" in RES and not a.force:
    sys.exit("\n镜像不满足要求，没有推送(确认要推加 --force)")

# ---------------------------------------------------------------- 2. 推到 ECR
print(f"\n== 2. 推到 ECR({region})")
S = boto3.Session(region_name=region)
acct = S.client("sts").get_caller_identity()["Account"]
ecr = S.client("ecr")
host = f"{acct}.dkr.ecr.{region}.amazonaws.com"
uri = f"{host}/{repo}:{tag}"
try:
    d = ecr.describe_repositories(repositoryNames=[repo])["repositories"][0]
    out("OK", "ECR 仓库", f"{repo} 已存在(tag {'不可覆盖' if d.get('imageTagMutability') == 'IMMUTABLE' else '可覆盖'})")
    immutable = d.get("imageTagMutability") == "IMMUTABLE"
except ecr.exceptions.RepositoryNotFoundException:
    ecr.create_repository(repositoryName=repo, imageTagMutability="IMMUTABLE",
                          imageScanningConfiguration={"scanOnPush": True}, encryptionConfiguration={"encryptionType": "AES256"},
                          tags=[{"Key": "Project", "Value": prefix or repo}])
    out("OK", "ECR 仓库", f"已创建 {repo}(私有、tag 不可覆盖、推送时扫描漏洞)")
    immutable = True
try:
    ecr.describe_images(repositoryName=repo, imageIds=[{"imageTag": tag}])
    if immutable:
        sys.exit(f"❌ {uri} 已存在且不可覆盖：改了镜像就换一个新 tag，如 --tag {tag}-2")
    out("WARN", "tag", f"{tag} 已存在，会被覆盖")
except ecr.exceptions.ImageNotFoundException:
    pass

tok = ecr.get_authorization_token()["authorizationData"][0]
user, pw = base64.b64decode(tok["authorizationToken"]).decode().split(":", 1)
r = run(["docker", "login", "--username", user, "--password-stdin", host], input=pw)
if r.returncode:
    sys.exit(f"❌ docker login 失败：{r.stderr.strip()[:200]}")
if run(["docker", "tag", a.image, uri]).returncode:
    sys.exit("❌ docker tag 失败")
print(f"   docker push {uri}", flush=True)
if subprocess.run(["docker", "push", uri]).returncode:
    sys.exit("❌ docker push 失败(见上方输出)")
img = ecr.describe_images(repositoryName=repo, imageIds=[{"imageTag": tag}])["imageDetails"][0]
out("OK", "已推送", f"{uri}  digest {img['imageDigest'][:19]}…  压缩后 {img.get('imageSizeInBytes', 0) / 2**30:.1f} GB")

# ---------------------------------------------------------------- 3. 配置
print("\n== 3. 配置")
if a.set_config:
    if not os.path.exists(CFG_PATH):
        sys.exit(f"没有 {CFG_PATH}：先 cp infra/config.env.example infra/config.env，或手动填 HERMES_IMAGE={uri}")
    lines = open(CFG_PATH, encoding="utf-8").read().splitlines()
    hit = False
    for i, l in enumerate(lines):
        if re.match(r"^\s*HERMES_IMAGE\s*=", l):
            lines[i], hit = f"HERMES_IMAGE={uri}", True
    if not hit:
        lines.append(f"HERMES_IMAGE={uri}")
    open(CFG_PATH, "w", encoding="utf-8").write("\n".join(lines) + "\n")
    out("OK", "config.env", f"已写入 HERMES_IMAGE={uri}")
    if cfg.get("HERMES_IMAGE") and cfg["HERMES_IMAGE"] != uri:
        print("   换了镜像：已部署过的话把 IMAGE_TAG 也换成新值，再 deploy.py build + runtime")
else:
    print(f"填配置时把这一行写进 infra/config.env：\n\n  HERMES_IMAGE={uri}\n")
print("下一步：" + ("" if a.set_config else "填好 infra/config.env，") + "python infra/check.py，然后 python infra/deploy.py")
