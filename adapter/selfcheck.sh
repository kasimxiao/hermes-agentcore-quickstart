#!/bin/sh
# 构建期自检：确认客户镜像具备适配层依赖的 Hermes 接口(任何一项失败则构建失败，并说明原因)
set -u
fail=0
ok()  { echo "[selfcheck] OK   $1"; }
bad() { echo "[selfcheck] FAIL $1"; fail=1; }
arch=$(uname -m); [ "$arch" = "aarch64" ] && ok "架构 arm64" || bad "架构是 $arch，AgentCore Runtime 只支持 linux/arm64"
command -v hermes >/dev/null && ok "hermes 命令在 PATH 上($(command -v hermes))" || bad "找不到 hermes 命令"
hermes --version 2>/dev/null | head -1 | sed 's/^/[selfcheck]      版本 /'
hermes gateway run --help 2>/dev/null | grep -q -- "--no-supervise" && ok "hermes gateway run --no-supervise" \
  || bad "hermes gateway run 不支持 --no-supervise(适配层用它在前台拉起网关)"
[ -x /init ] && ok "s6 入口 /init 存在" || echo "[selfcheck] WARN 没有 /init：确认镜像 ENTRYPOINT 会把 CMD 以 hermes 用户运行"
id hermes >/dev/null 2>&1 && ok "hermes 用户($(id -u hermes))" || echo "[selfcheck] WARN 没有 hermes 用户：会以镜像默认用户运行"
/opt/ent/venv/bin/python - <<'PY' || fail=1
import ast
for f in ("/opt/shim/shim.py", "/opt/shim/ent_tools.py"):
    ast.parse(open(f).read())
import yaml
d = yaml.safe_load(open("/opt/ent/config-overlay.yaml")) or {}
assert isinstance(d, dict), "config-overlay.yaml 顶层必须是映射"
print("[selfcheck] OK   适配层语法、config-overlay.yaml 可解析")
PY
[ $fail -eq 0 ] && echo "[selfcheck] 全部通过" || { echo "[selfcheck] 有失败项，见上"; exit 1; }
