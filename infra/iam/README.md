# 所需 IAM 权限

| 文件 | 给谁 | 用途 |
| --- | --- | --- |
| `deployer-policy.json` | 运行 `infra/deploy.py`、`infra/cleanup.py` 的人或 CI | 建/改/删本项目的 S3 桶、ECR 仓库、CodeBuild 项目、IAM 角色、AgentCore runtime(和可选的 Code Interpreter)、定时任务的 Lambda 和 Scheduler 计划组，并读构建/运行日志 |
| `app-policy.json` | 业务后端，或运行 `client/hermes_client.py` 的测试人员 | 调用 runtime、停止会话、上传附件、下载生成文件；可选：管理用户的个人 MCP 凭证、列出/删除用户的定时任务并读取执行结果 |

runtime、CodeBuild、Code Interpreter 自己用的执行角色由 `deploy.py` 自动创建(名字都是 `<PREFIX>-*`)，策略内容会导出到 `infra/policies/`，不需要另外准备。

## 用法

把占位符替换成实际值(与 `infra/config.env` 一致)：

| 占位符 | 示例 |
| --- | --- |
| `<ACCOUNT>` | 123456789012 |
| `<REGION>` | us-east-1 |
| `<PREFIX>` | hermes-qs |
| `<PREFIX_UNDERSCORE>` | hermes_qs(`PREFIX` 里的 `-` 换成 `_`，AgentCore 资源名不允许 `-`) |

```bash
sed -e 's/<PREFIX_UNDERSCORE>/hermes_qs/g' -e 's/<PREFIX>/hermes-qs/g' \
    -e 's/<ACCOUNT>/123456789012/g' -e 's/<REGION>/us-east-1/g' deployer-policy.json > /tmp/deployer.json
aws iam create-policy --policy-name hermes-qs-deployer --policy-document file:///tmp/deployer.json
```

## 说明

- 如果在 `config.env` 里设置了 `BUCKET`(使用已有的桶)，把两个文件里的桶名 `<PREFIX>-<ACCOUNT>-<REGION>` 换成实际桶名。
- 不开代码沙箱(`TERMINAL_BACKEND=local`)时，`AgentCoreCodeInterpreterOptional` 这一段可以删掉。
- 不让业务后端管理个人 MCP 凭证时，`PersonalMcpSecretsOptional` 这一段可以删掉。
- `InvokeAgentRuntimeForUser` 是因为调用时带了 `runtimeUserId`；业务后端不传这个参数时可以去掉。
- 生产环境建议把 `app-policy.json` 里的 `runtime/<PREFIX_UNDERSCORE>_*` 改成具体的 runtime ARN(见 `infra/state.json`)。
- 需要在本机 `docker push` 镜像到 ECR 时，另加 `ecr:GetAuthorizationToken` 和对应仓库的推送权限。
- 你的 Hermes 基础镜像若在**其他账号**的 ECR：`deploy.py` 会自动给 `<PREFIX>-codebuild` 角色加上该仓库的拉取权限，但还需要对方仓库的仓库策略允许这个角色拉取。
- 创建 runtime / Code Interpreter 时资源 ID 还不存在，IAM 按 `runtime/*` 校验，所以 `AgentCoreCreateTaggedWithPrefix` 用 `aws:RequestTag/Project = <PREFIX>` 限定：只能创建带本项目标签的资源(`deploy.py` 创建时会打这个标签)。
- 定时任务(`SCHEDULED_TASKS=enabled`，见 docs/10)：`CronRunnerLambda`、`SchedulerGroups`、`SchedulerDeleteSchedulesInGroups`、`SchedulerList` 四段，以及 `PassRole` 给 `lambda.amazonaws.com`。删除计划组时 Scheduler 会逐个删除组里的计划，所以清理需要 `scheduler:DeleteSchedule`(实测缺少时 `DeleteScheduleGroup` 报 AccessDenied)。`SCHEDULED_TASKS=disabled` 时这几段可以删掉。
- `app-policy.json` 里 `scheduler:ListSchedules` 只能写 `Resource: "*"`(该动作不支持按资源限定，实测写成计划 ARN 会被拒)；`GetSchedule` / `DeleteSchedule` 限定在 `<PREFIX>-*` 计划组。只在业务页面需要展示/删除定时任务时才加这几条。
