# =============================================================================
# Hermes Agent on AgentCore Runtime V2：在客户自己的 Hermes 镜像上"只加层"
#   BASE = 客户的 Hermes 镜像(必须是 linux/arm64；Hermes v0.23.x，可以有轻微改造)
#   不改 ENTRYPOINT(仍是原镜像的 s6 /init，降权到 hermes 用户)，只把 CMD 换成适配层
# 增量内容：
#   /opt/ent/venv        适配层与本地工具用的 Python 依赖(mcp、boto3、pyyaml)
#   /opt/ent/proxy       mcp-proxy-for-aws(SigV4 代签，接 AgentCore Gateway / MCP Runtime 时用)
#   /opt/shim            shim.py(适配层) + ent_tools.py(本地 MCP 工具)
#   /opt/ent/hermes-plugins/agentcore_ci  可选：代码执行放到 AgentCore Code Interpreter(ENT_TERMINAL_BACKEND=agentcore_ci 时启用)
#   /opt/ent/config-overlay.yaml          客户自己的 Hermes 配置覆盖(适配层生成 config.yaml 后深度合并)
# =============================================================================
ARG BASE
FROM ${BASE}
USER root
ARG MCP_PROXY_VERSION=2.0.1
ARG INSTALL_AWSCLI=0
# 依赖安装：优先用 Hermes 自带的 uv(/opt/hermes/tools 下)，没有就用 python3 -m venv + pip
RUN set -eu; \
    PY=$(command -v python3 || echo /usr/local/bin/python3); echo "python=$PY"; "$PY" --version; \
    UVB=$(find /opt/hermes/tools -type f -name uv -perm -u+x 2>/dev/null | head -1 || true); echo "uv=${UVB:-none}"; \
    mk() { if [ -n "$UVB" ]; then "$UVB" venv "$1" --python "$PY"; else "$PY" -m venv "$1"; fi; }; \
    pi() { v="$1"; shift; if [ -n "$UVB" ]; then "$UVB" pip install --python "$v/bin/python" --no-cache "$@"; else "$v/bin/pip" install -q --no-cache-dir "$@"; fi; }; \
    mk /opt/ent/proxy && pi /opt/ent/proxy "mcp-proxy-for-aws-cli==${MCP_PROXY_VERSION}" && \
    /opt/ent/proxy/bin/mcp-proxy-for-aws --help >/dev/null && \
    mk /opt/ent/venv && pi /opt/ent/venv "mcp==1.25.0" "boto3>=1.42" "pyyaml>=6" && \
    /opt/ent/venv/bin/python -c "import mcp, boto3, yaml; print('boto3', boto3.__version__)"
# 可选：AWS CLI v2(调试用，生产可不装)
ARG TARGETARCH
RUN set -eu; if [ "$INSTALL_AWSCLI" = "1" ]; then a=$([ "${TARGETARCH:-arm64}" = "arm64" ] && echo aarch64 || echo x86_64); \
    curl -fsSL -o /tmp/awscli.zip "https://awscli.amazonaws.com/awscli-exe-linux-${a}.zip" && cd /tmp && \
    (command -v unzip >/dev/null || (apt-get update && apt-get install -y --no-install-recommends unzip && rm -rf /var/lib/apt/lists/*)) && \
    unzip -q awscli.zip && ./aws/install -i /opt/ent/awscli -b /usr/local/bin && rm -rf /tmp/aws /tmp/awscli.zip; fi
RUN install -d -m 0755 /opt/shim /opt/ent/empty-skills
COPY --chmod=0644 shim.py ent_tools.py /opt/shim/
COPY --chmod=0644 config-overlay.yaml /opt/ent/config-overlay.yaml
COPY --chmod=0755 selfcheck.sh /opt/shim/selfcheck.sh
COPY hermes-plugins/agentcore_ci/ /opt/ent/hermes-plugins/agentcore_ci/
COPY ci-home/ /opt/ent/ci-home/
RUN find /opt/ent/hermes-plugins /opt/ent/ci-home -type d -exec chmod 0755 {} + && \
    find /opt/ent/hermes-plugins /opt/ent/ci-home -type f -exec chmod 0644 {} + && \
    /opt/shim/selfcheck.sh
ENV HERMES_CI_HOME_OVERLAY=/opt/ent/ci-home
# VM 被回收(空闲超时 / stop / 超过最长存活)时：平台发 SIGTERM，约 8~9 s 后强杀(实测)。镜像若用 s6-overlay 做 PID 1，
# 它默认只给进程 3 s(S6_KILL_GRACETIME=3000)。放宽到 7 s，让适配层有时间做最后一次备份；不用 s6 的镜像忽略这两个变量
ENV S6_KILL_GRACETIME=7000 S6_SERVICES_GRACETIME=3000
EXPOSE 8080
CMD [ "/opt/ent/venv/bin/python", "/opt/shim/shim.py" ]
