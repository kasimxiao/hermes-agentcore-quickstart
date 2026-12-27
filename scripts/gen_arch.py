#!/usr/bin/env python3
"""生成 docs/architecture.drawio(再用 draw.io 导出 docs/architecture.png)：
  python scripts/gen_arch.py
  /Applications/draw.io.app/Contents/MacOS/draw.io -x -f png -s 2 -o docs/architecture.png docs/architecture.drawio"""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent))
from _drawio_lib import *  # noqa

CAT["store"] = ("#E8F5E9", "#1B3A1F", "#7AA116", "Storage")
CAT["app"] = ("#FCE4EC", "#3D1F2E", "#E7157B", "App Integration")
CAT["dev"] = ("#F3E5F5", "#2E1F33", "#C925D1", "Developer Tools")

V("Hermes Agent on Amazon Bedrock AgentCore Runtime V2：快速测试包架构", 40, 20, 2100, 40,
  f"text;html=1;fontSize=28;fontStyle=1;align=left;verticalAlign=middle;fontColor=light-dark({TXT},#FFFFFF);{F}")
V("你的 Hermes 镜像 + 一层适配层（Hermes 本体不改）· 每岗位一个 Runtime 与执行角色 · 每用户一个固定会话（独立 microVM）· 资源名都以 &lt;PREFIX&gt; 开头 · 方案设计：王骁", 40, 62, 2100, 26,
  f"text;html=1;fontSize=16;align=left;verticalAlign=middle;fontColor=light-dark(#5A6C86,#AAB4C0);{F}")
V("", 40, 94, 2100, 3, "line;strokeColor=#FF9900;strokeWidth=3;fillColor=none;html=1;")

# ---------- 左侧：调用方与部署方 ----------
users = V("最终用户", 40, 160, 150, 130,
          f"rounded=1;arcSize=6;whiteSpace=wrap;html=1;container=1;collapsible=0;fillColor=light-dark(#f5f5f5,#2A2F36);"
          f"fillStyle=auto;strokeColor=light-dark(#666666,#AAAAAA);verticalAlign=top;fontStyle=1;fontSize=12;"
          f"fontColor=light-dark({TXT},#E6E6E6);{F}")
V("Web / IM / App", 51, 30, 48, 48,
  f"sketch=0;outlineConnect=0;fontColor=light-dark({TXT},#E6E6E6);fillColor=light-dark(#232F3D,#E6E6E6);strokeColor=none;"
  f"verticalLabelPosition=bottom;verticalAlign=top;align=center;html=1;fontSize=11;aspect=fixed;pointerEvents=1;"
  f"shape=mxgraph.aws4.users;{F}", parent=users)
bff = note("<b>业务后端（BFF）/ 测试客户端</b><br>client/hermes_client.py 模拟<br>① 登录后算 sid = f(岗位 | 用户)<br>② 按岗位选 Runtime<br>③ IAM 调 InvokeAgentRuntime<br>　runtimeSessionId = runtimeUserId = sid<br>④ 附件放 inbox/，生成文件从 outbox/ 取<br>权限：infra/iam/app-policy.json",
           230, 150, 230, 210, stroke="#5A6C86")
dep = note("<b>部署者：infra/deploy.py</b><br>按 config.env 建全部资源<br>deploy.py org：org-content/ → S3 org/<br>deploy.py runtime &lt;岗位&gt;：新增岗位<br>权限：infra/iam/deployer-policy.json",
           230, 400, 230, 130, stroke="#7AA116")
ext_sch = note("<b>自建调度系统（方式 B，可选）</b><br>XXL-JOB / Airflow / CronJob …<br>到点调 action = cron_run", 230, 580, 230, 100, stroke="#E7157B")
ext = note("<b>企业 MCP / 外部 MCP</b><br>org-content 的 mcp.yaml（企业）<br>个人 MCP（按 PERSONAL_MCP 策略）<br><b>第三方模型供应商</b><br>（MODEL_PROVIDER 不是 bedrock 时）",
           230, 740, 230, 130, stroke="#5A6C86")

# ---------- AWS Cloud ----------
group("AWS Cloud · &lt;REGION&gt;", 500, 120, 1090, 990, stroke="light-dark(#232F3E,#C8CED6)", grIcon="group_aws_cloud_alt")
group("Amazon Bedrock AgentCore Runtime V2（每岗位一个 Runtime，同一镜像）", 530, 160, 620, 420, stroke="#01A88D")
ra = service("aiml", "Runtime<br>&lt;prefix&gt;_&lt;岗位 A&gt;", "bedrock", 550, 210)
va = group("microVM（每用户一个）· 执行角色 &lt;PREFIX&gt;-rt-&lt;岗位 A&gt;", 695, 192, 440, 178, stroke="#01A88D", dashed=False)
BOX = (f"rounded=1;arcSize=8;whiteSpace=wrap;html=1;fillColor=light-dark(#FFFFFF,#1E2630);fillStyle=auto;"
       f"fontSize=10;fontColor=light-dark({TXT},#E6E6E6);align=center;verticalAlign=middle;{F}")
shim = V("<b>适配层（shim）</b><br>:8080 /ping、/invocations<br>合成配置 · 备份恢复<br>防篡改 · 回收前补备份", 708, 222, 128, 74, BOX + "strokeColor=#FF9900;strokeWidth=2;")
hgw = V("<b>Hermes 网关</b><br>127.0.0.1:8642<br>你的镜像，不改", 856, 222, 120, 74, BOX + "strokeColor=#01A88D;")
tools = V("<b>MCP 工具进程</b><br>企业 / 个人 MCP<br>org-local：定时任务、<br>个人 MCP 管理", 996, 222, 126, 74, BOX + "strokeColor=#5A6C86;")
E(shim, hgw, SOLID, ex=(1, 0.5), en=(0, 0.5))
E(hgw, tools, SOLID, ex=(1, 0.5), en=(0, 0.5))
V("/mnt/org-common、/mnt/org-role ← S3 org/ 只读挂载<br>HERMES_HOME 在 VM 本地盘；每轮备份两份：① 会话存储 /mnt/home ② S3", 708, 304, 420, 56,
  f"text;html=1;whiteSpace=wrap;fontSize=11;align=left;verticalAlign=middle;fontColor=light-dark({TXT},#E6E6E6);{F}")
rb = service("aiml", "Runtime<br>&lt;prefix&gt;_&lt;岗位 B&gt;", "bedrock", 550, 390)
vb = note("<b>岗位 B</b> · 执行角色 &lt;PREFIX&gt;-rt-&lt;岗位 B&gt;<br>同一镜像，进程结构同上；只挂载 org/common 与 org/roles/&lt;岗位 B&gt;<br>只能读写本用户的 users/&lt;sid&gt;/、本用户的 Secrets<br>额外权限：infra/role-policies/&lt;岗位&gt;.json", 695, 385, 440, 105, stroke="#01A88D")
img = V("<b>镜像</b> = 你的 Hermes 镜像（不改）+ 一层适配层<br>（shim、ent_tools、agentcore_ci 插件）；构建时自检 arm64 / hermes 命令", 695, 505, 330, 56,
        f"rounded=1;arcSize=8;whiteSpace=wrap;html=1;fontSize=11;align=left;verticalAlign=middle;spacingLeft=8;fillColor=light-dark(#FFF7E6,#3A2A1C);fillStyle=auto;strokeColor=#FF9900;fontColor=light-dark({TXT},#E6E6E6);{F}")

group("构建 · 定时任务（方式 A，SCHEDULED_TASKS=enabled）", 530, 620, 620, 220, stroke="#5A6C86")
cb = service("dev", "CodeBuild<br>&lt;PREFIX&gt;-build", "codebuild", 550, 670)
ecr = service("containers", "Amazon ECR<br>&lt;PREFIX&gt;", "ecr", 700, 670)
eb = service("app", "EventBridge Scheduler<br>组 &lt;PREFIX&gt;-&lt;岗位&gt;", "eventbridge", 860, 670)
runner = service("compute", "Lambda<br>&lt;PREFIX&gt;-cron-runner", "lambda", 1010, 670)

# ---------- 右侧 ----------
s3 = service("store", "Amazon S3<br>数据桶", "s3", 1190, 180)
note("org/common/ · org/roles/&lt;岗位&gt;/<br>  skills/、mcp.yaml、hermes-config.yaml<br>  （企业内容，只读挂载）<br>users/&lt;sid&gt;/<br>  backup/（历史、记忆、个人 skill）<br>  inbox/ 附件 · outbox/ 生成文件<br>  cron-output/ 定时任务结果",
     1330, 175, 240, 150, stroke="#7AA116", size=10)
sm = service("sec", "Secrets Manager<br>密钥与凭证", "secrets_manager", 1190, 360)
br = service("aiml", "Amazon Bedrock<br>（默认模型）", "bedrock", 1190, 530)
cin = service("aiml", "AgentCore<br>Code Interpreter", "bedrock", 1400, 440, catlabel="AI/ML")
note("<b>代码沙箱（可选）</b><br>TERMINAL_BACKEND=agentcore_ci<br>终端 / 代码执行 / 文件工具转到沙箱<br>沙箱内无 AWS 凭证、无 Hermes 数据", 1360, 560, 220, 82, stroke="#01A88D", size=10)
cw = service("mgmt", "CloudWatch Logs<br>运行与构建日志", "cloudwatch_2", 1190, 900)

# ---------- 连线 ----------
E(users, bff, SOLID, ex=(1, 0.4), en=(0, 0.3))
badge(1, 198, 180)
E(bff, ra, SOLID, ex=(1, 0.5), en=(0, 0.5), pts=[(510, 255), (510, 270)])
E(ra, shim, SOLID, ex=(1, 0.5), en=(0, 0.5))
E(bff, rb, SOLID, ex=(1, 0.8), en=(0, 0.4), pts=[(510, 318), (510, 438)])
E(rb, vb, SOLID, ex=(1, 0.4), en=(0, 0.5))
badge(2, 470, 215)
E(va, s3, DASH, ex=(1, 0.3), en=(0, 0.5))
badge(3, 1150, 205)
E(dep, s3, DASH, ex=(1, 0.4), en=(0.5, 0), pts=[(490, 452), (490, 110), (1250, 110)])
badge(4, 470, 400)
E(dep, cb, DASH, ex=(1, 0.8), en=(0, 0.5), pts=[(480, 504), (480, 730)])
E(cb, ecr, SOLID, ex=(1, 0.5), en=(0, 0.5))
E(ecr, img, DASH, ex=(0.5, 0), en=(0.2, 1))
badge(5, 720, 600)
E(vb, br, SOLID, ex=(1, 0.9), en=(0, 0.5), pts=[(1165, 480), (1165, 590)])
badge(6, 1150, 500)
E(va, sm, DASH, ex=(1, 0.8), en=(0, 0.5), pts=[(1160, 334), (1160, 420)])
badge(7, 1150, 330)
E(vb, cin, SOLID, ex=(1, 0.6), en=(0, 0.5), pts=[(1175, 448), (1175, 500)])
badge(8, 1330, 505)
E(rb, ext, SOLID, ex=(0.5, 1), en=(1, 0.5), pts=[(610, 600), (520, 600), (520, 805)])
badge(9, 480, 760)
E(eb, runner, SOLID, ex=(1, 0.5), en=(0, 0.5))
E(runner, vb, SOLID, ex=(0.5, 0), en=(0.83, 1))
badge(10, 1085, 590)
E(ext_sch, rb, SOLID, ex=(1, 0.5), en=(0, 0.75), pts=[(500, 630), (500, 480)])
badge(11, 470, 640)

# ---------- 步骤说明 ----------
V("", 1620, 120, 520, 990,
  f"rounded=1;arcSize=2;whiteSpace=wrap;html=1;fillColor=light-dark(#EDF3FF,#305363);fillStyle=auto;"
  f"strokeColor=light-dark(#B9C8E6,#4A6C7E);{F}")
V("<b>步骤说明</b>", 1640, 135, 480, 30,
  f"text;html=1;fontSize=18;align=left;verticalAlign=middle;fontColor=light-dark({TXT},#FFFFFF);{F}")
steps = [
    "最终用户经你们的业务后端（BFF）访问；测试时用 client/hermes_client.py 模拟 BFF。",
    "BFF 按岗位选 Runtime，用 IAM 调 InvokeAgentRuntime，runtimeSessionId = runtimeUserId = sid；sid 从第一天起就带岗位。同一用户总回到自己的 microVM。",
    "S3 org/ 只读挂载，适配层合成 Hermes 配置（每 20 s 对账）；用户数据在 VM 本地盘，每轮备份到会话存储与 S3 users/&lt;sid&gt;/（执行角色和桶策略都按 sid 锁定前缀）。",
    "deploy.py 建全部资源；deploy.py org 发布企业 skill / MCP / 配置覆盖，新会话立即生效、已在跑的会话约 20 s，不重建镜像。",
    "CodeBuild 在你的镜像上加适配层并自检，推到 ECR；Runtime 拉镜像后做快照，新用户从快照克隆 microVM。",
    "Hermes 调模型：默认 Amazon Bedrock，也可以用 Hermes 支持的任意供应商（MODEL_PROVIDER）。",
    "适配层读 Secrets Manager：模型 key（MODEL_SECRET）、企业共用令牌（ORG_SECRET）、本用户的个人 MCP 凭证，注入 Hermes 环境。",
    "可选：终端命令、代码执行、文件工具经 agentcore_ci 插件转到 AgentCore Code Interpreter；生成文件每轮取回后交付到 S3 outbox/。",
    "企业 MCP 按 mcp.yaml 连接；个人 MCP 按 PERSONAL_MCP 策略（禁用 / 允许列表 / 全部放开）。",
    "定时任务方式 A：用户在对话里建任务，计划建在本岗位的组里、名字前缀 = sid（IAM 约束）；到点 Runner Lambda 回读计划，用同一 sid 调 Runtime（cron_run），结果进历史和 S3 cron-output/。",
    "定时任务方式 B：你们的调度系统到点直接调 cron_run（SCHEDULED_TASKS=disabled 时不建方式 A 的资源）。",
]
y = 175
for i, txt in enumerate(steps, 1):
    badge(i, 1640, y + 2)
    V(txt, 1678, y - 4, 450, 72,
      f"text;html=1;whiteSpace=wrap;fontSize=12;align=left;verticalAlign=top;fontColor=light-dark({TXT},#E6E6E6);{F}")
    y += 76
ly = 1010
V("", 1640, ly, 480, 86,
  f"rounded=1;arcSize=4;whiteSpace=wrap;html=1;fillColor=light-dark(#FFFFFF,#24414F);fillStyle=auto;"
  f"strokeColor=light-dark(#B9C8E6,#4A6C7E);{F}")
for k, (sty, txt) in enumerate([(SOLID, "实线：请求 / 数据流"), (DASH, "虚线：部署、发布、挂载、备份、凭证")]):
    yy = ly + 26 + k * 32
    a = V("", 1660, yy, 1, 1, "point;html=1;strokeColor=none;fillColor=none;")
    b = V("", 1740, yy, 1, 1, "point;html=1;strokeColor=none;fillColor=none;")
    E(a, b, sty)
    V(txt, 1755, yy - 12, 350, 24,
      f"text;html=1;fontSize=12;align=left;verticalAlign=middle;fontColor=light-dark({TXT},#E6E6E6);{F}")

xml = ('<mxfile host="drawio"><diagram id="arch" name="architecture"><mxGraphModel dx="1600" dy="1000" grid="1" '
       'gridSize="10" guides="1" tooltips="1" connect="1" arrows="1" fold="1" page="1" pageScale="1" '
       'pageWidth="2180" pageHeight="1140" math="0" shadow="0"><root><mxCell id="0"/><mxCell id="1" parent="0"/>'
       + "".join(cells) + "</root></mxGraphModel></diagram></mxfile>")
out = Path(__file__).resolve().parent.parent / "docs" / "architecture.drawio"
out.write_text(xml, encoding="utf-8")
print(out)
