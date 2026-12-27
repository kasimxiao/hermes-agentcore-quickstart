# Hermes Agent on AgentCore Runtime V2 —— 快速测试包

把**你自己的 Hermes Agent 镜像**(v0.23.x，可以有轻微改造)原样跑到 Amazon Bedrock AgentCore Runtime V2 上：每个用户一个独立的 microVM(独立内核)，对话历史、个人 skill 自动备份到 S3，企业 skill 从 S3 挂载、发布后新会话即生效。

支持多岗位(每岗位一个 runtime)、可选的代码沙箱(Code Interpreter)、用户在对话里创建的定时任务(EventBridge Scheduler 到点调用，用户离线也执行)。

Hermes 本体不改一行：在你的镜像上**只加一层**适配层(`adapter/`)，由它对接 AgentCore 的调用协议、准备用户数据和配置，再交给镜像里原来的 Hermes 网关。

```
业务后端 / 测试客户端 ──InvokeAgentRuntime(runtimeSessionId=用户)──▶ AgentCore Runtime V2
                                                                       │ 每个用户一个 microVM
                                                                       ▼
                                   ┌──────────── 你的 Hermes 镜像 + 适配层 ────────────┐
                                   │ 适配层 :8080 ──转发──▶ Hermes 网关 127.0.0.1:8642 │
                                   │  恢复/备份用户数据      Agent 循环 → 模型(Bedrock 或任意供应商)│
                                   └───────────────────────────────────────────────────┘
                     S3：org/(企业 skill，只读挂载)   users/<用户>/(备份、附件、生成文件)
```

## 目录

| 路径 | 内容 |
| --- | --- |
| `adapter/` | 镜像构建上下文：`Dockerfile`(在你的镜像上加层)、`shim.py`(适配层)、`ent_tools.py`(本地 MCP 工具)、`config-overlay.yaml`(保留你自己的 Hermes 配置)、`selfcheck.sh`(构建期兼容性自检)、`hermes-plugins/agentcore_ci`(可选：代码执行放到 Code Interpreter) |
| `infra/` | `deploy.py` 一键部署、`cleanup.py` 一键清理、`lambda/cron_runner.py` 定时任务执行器、`config.env.example` 配置模板、`iam/` 所需权限策略(部署者 / 业务调用方)、`role-policies/` 岗位额外权限 |
| `client/hermes_client.py` | 命令行测试客户端(对话、流式、附件、历史、停止会话、定时任务) |
| `tests/acceptance.py` | 自动验收：部署后一条命令跑 20 多项检查，输出通过/失败表(见 09) |
| `org-content/` | 企业内容：`common/`(所有岗位)、`roles/<岗位>/`(岗位专属)，各自可放 `skills/`、`mcp.yaml`、`hermes-config.yaml` |
| `docs/` | 详细说明(见下) |

## 30 分钟跑通

**前提**(完整清单、配置项和权限说明见 [docs/00-快速部署与权限.md](docs/00-快速部署与权限.md))：一个 AWS 账号，凭证需要管理员权限，或 `infra/iam/deployer-policy.json` 里的权限；调用方需要 `infra/iam/app-policy.json` 里的权限；本机 Python 3.10+；一个模型：默认用 Bedrock(需在该区域开通，默认 Claude Sonnet 4.6)，也可以用 Hermes 支持的任意其他供应商(API key 存 Secrets Manager，配置 `MODEL_PROVIDER` / `MODEL_SECRET`)；你的 Hermes 镜像有 **linux/arm64** 版本，并且 CodeBuild 能拉到(公共仓库，或本账号 ECR)。本机**不需要** Docker——镜像在 AWS CodeBuild(ARM)里构建。

```bash
# 0. 依赖(需要 boto3 >= 1.45)
python3 -m venv .venv && . .venv/bin/activate && pip install -U boto3 pyyaml

# 1. 配置：至少改 REGION / PREFIX / HERMES_IMAGE / MODEL
cp infra/config.env.example infra/config.env && vi infra/config.env

# 2. 部署(约 15~20 分钟：建桶/ECR → CodeBuild 构建镜像 → 建执行角色与 runtime)
python infra/deploy.py

# 3. 测试
python client/hermes_client.py alice chat "你好，你能做什么？"
python client/hermes_client.py alice stream "用三句话介绍 AgentCore Runtime"
python client/hermes_client.py alice sessions
python client/hermes_client.py bob   chat "我是谁？你记得 alice 说过什么吗？"   # bob 在另一个 microVM，看不到 alice 的数据
```

部署完成后建议先跑一遍自动验收：`python tests/acceptance.py`(约 10 分钟，见 [09](docs/09-验证范围与能力边界.md))。

镜像不兼容时，构建会在 `selfcheck.sh` 一步失败并写明原因(见 [docs/02-镜像构建.md](docs/02-镜像构建.md))。

## 接下来看

| 文档 | 讲什么 |
| --- | --- |
| [00-快速部署与权限](docs/00-快速部署与权限.md) | **先看这篇**：准备清单、`config.env` 每一项、部署权限、调用权限、自动创建的执行角色 |
| [01-架构与分工](docs/01-架构与分工.md) | 平台、业务后端、适配层各做什么；数据放在哪；隔离靠什么 |
| [02-镜像构建](docs/02-镜像构建.md) | 你的镜像需要满足什么、增量层加了什么、怎么构建/改造后重建 |
| [03-适配层说明](docs/03-适配层说明.md) | 适配层的生命周期、环境变量、生成的 Hermes 配置、怎么保留你自己的配置 |
| [04-调用说明](docs/04-调用说明.md) | 业务后端怎么调：会话 ID 规则、请求/响应格式、流式事件、附件与生成文件 |
| [05-测试清单](docs/05-测试清单.md) | 建议的测试项、操作步骤和预期现象 |
| [06-排错与清理](docs/06-排错与清理.md) | 常见问题、日志在哪、怎么清理 |
| [07-代码沙箱插件](docs/07-代码沙箱插件.md) | 用 Hermes 终端后端插件把代码执行放到 AgentCore Code Interpreter：怎么开、怎么改、你的 Hermes 有改造时要查什么 |
| [08-岗位与权限维护](docs/08-岗位与权限维护.md) | 多岗位时怎么维护各自的 skill、MCP、Hermes 配置和 AWS 权限，执行步骤 |
| [09-验证范围与能力边界](docs/09-验证范围与能力边界.md) | 客户常测的场景逐项列出：是否支持、怎么验证、实测结果；本包没有覆盖的能力 |
| [10-定时任务](docs/10-定时任务.md) | 用户在对话里建定时任务(一次性 / 周期)：原理、配置、用法、结果在哪、隔离、排错 |

## 清理

```bash
python infra/cleanup.py                 # 先列出将删除的资源
python infra/cleanup.py --yes           # 删除(S3 桶默认保留，含用户数据)
python infra/cleanup.py --yes --delete-bucket
```
