---
name: org-file-delivery
description: "AnyCompany 文件收发规范：读取用户上传的附件、生成 Excel/Word/PPT/Markdown 等文件交付给用户(所有岗位)"
version: 1.3.0
author: AnyCompany 平台组
metadata:
  hermes:
    tags: [enterprise, files, attachments]
---

# 文件收发规范(企业通用 skill)

## 读取附件
- 用户上传的附件已由平台下载到 `/opt/data/ent-home/workspace/inbox/<id>/<文件名>`，本轮的完整路径写在用户消息的「[附件]」段落里。
- PDF / Word / Excel / PPT / CSV / Markdown：直接用 `read_file` 读取(会自动抽取文本、表格)。表格需要计算时用 `python3` + `openpyxl` 读。
- `read_file` 对 PDF 抽不出文字(扫描件或未嵌入字体)时，改用 `python3 -c "import pypdf; ..."` 的 `page.extract_text()` 读取，不要手工解析 PDF 字节流。
- 图片已随消息内联给你，直接看图回答即可。
- 总结附件时注明"来源：用户上传的 <文件名>"。

## 交付文件
- 需要交给用户的文件**一律写到本对话的交付目录 `/opt/data/ent-home/workspace/outbox/<对话ID>/`**：完整路径每轮都写在系统提示「[企业文件约定]」里(目录已建好)，照抄那个路径，**不要**写到 `outbox/` 根目录或别的对话的目录。
- 同一个员工可能同时开着多个对话，每个对话只发布自己目录里的文件；写到根目录的文件在多个对话同时进行时无法确定归属，不会附上下载链接。
- 文件名用中文或英文的有意义名字(如 `市场部预算汇总-2026Q4.xlsx`)，直接放在交付目录下，不要再建子目录。
- 平台在本轮回复结束后自动把交付目录里本轮新生成的文件上传并给用户下载链接；回复里写清生成了哪些文件、各包含什么即可，**不要**让用户去本地路径取文件。
- 生成方式(`python3` 已自带以下库)：
  - Excel：`openpyxl`(或 `xlsxwriter`)，第一行表头加粗，数值列用数值类型
  - Word：`python-docx`(`import docx`)
  - PPT：`python-pptx`(`import pptx`)，每页一个标题 + 3~5 条要点
  - PDF：`reportlab`
  - Markdown / CSV：直接 `write_file`
- **在本轮内同步生成文件**：直接用 `terminal`/`execute_code` 跑 python 写文件，**不要**用 `delegate_task` 的后台(background/async)模式去生成交付文件——平台只在本轮结束时扫描交付目录，本轮结束后才写出的文件不会附上下载链接。
- 生成后用 `read_file` 回读一次确认内容正确，再回复用户。
- 同名文件会覆盖旧版本；用户要"再改一版"时用新文件名(如加 `-v2`)。

## 代码沙箱里的中文字体
- 命令和代码在隔离的代码沙箱(AgentCore Code Interpreter)里执行，路径与上面一致；交付文件照样写本对话的交付目录，平台会从沙箱取回。
- **matplotlib 已默认配置中文**(`font.family: DejaVu Sans, Droid Sans Fallback`)：直接写中文标题/标签即可，
  **不要**再设置 `font.family`、`font.sans-serif = ['SimHei']` 之类(沙箱里没有 SimHei/微软雅黑，改了反而缺字)。
- reportlab 生成中文 PDF：`pdfmetrics.registerFont(TTFont("CJK", "/usr/share/fonts/google-droid-sans-fonts/DroidSansFallbackFull.ttf"))` 后用 `CJK` 字体。
- PIL 画中文：`ImageFont.truetype("/usr/share/fonts/google-droid-sans-fonts/DroidSansFallbackFull.ttf", 24)`。
