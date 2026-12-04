# rclone 同步台（Dopame 迁移版）

把 **rclone v1.76.0**（MIT）搬进 Dopame：后端用 rclone 的远程控制接口（RC，`rclone rcd`）
管理远端、浏览目录、排队同步并实时回报进度；rclone 二进制随应用一起打包，不需要用户另行安装。

- 上游项目：<https://github.com/rclone/rclone>
- 迁移版本：`v1.76.0`（linux/amd64 官方构建）
- 上游许可证：MIT
- 应用 id：`rclone`
- 开发/验收工具链：`acdev 1.2.3`

---

## 一、随包内容与架构

| 组件 | 版本 | 说明 |
| --- | --- | --- |
| rclone | v1.76.0 | 官方 linux/amd64 二进制，随包放在 `public/runtime/rclone` |
| 应用后端 | Bun (`server.ts`) | 启动/守护 `rclone rcd`，代理 RC，任务队列、计划任务、历史与设置 |
| 页面 | `index.html` | 六页单页应用：概览 / 浏览 / 传输 / 历史 / 诊断 / 设置 |

```mermaid
flowchart LR
  U[页面 index.html] -- /api/* --> S[server.ts :3000]
  S -- SSE /api/events --> U
  S -- RC HTTP --> R[rclone rcd 127.0.0.1:5572]
  R -- config/create --> C[(rclone.conf)]
  R -- sync/sync · sync/copy --> F1[源目录]
  R -- sync/sync · sync/copy --> F2[目标目录]
  S -- job/status + core/stats(group) --> R
  S --> D[(SQLite app.db)]
  S --> SCH[计划任务调度器]
  R --> L[(rclone.log)]
  S -- /api/errors --> L
```

- **启动**：后端在应用数据目录准备 `rclone.conf` / `rclone.log`，从默认 `5572` 开始寻找可用端口，
  启动 `rclone rcd --rc-no-auth`；已有进程直接复用，并带健康检查与自动重启。
- **通信**：页面只访问应用后端（同源 `/api/*`）；后端通过 `127.0.0.1:<rcPort>` 调用 rclone RC。
  页面优先使用 SSE（`/api/events`，每秒快照）刷新，连接失败自动回退为 2.5 秒轮询。
- **队列**：所有同步任务写入 SQLite 队列，同一时间只运行一个；完成后自动启动下一个。
- **数据**：`$HOME/.local/share/acde/apps/rclone/`
  - `app.db`：SQLite（WAL）——远端、任务、计划任务、设置
  - `rclone.conf` / `rclone.log`：rclone 自己的配置与日志
  - 旧版本的 `remotes.json` / `history.json` 会在首次启动时自动迁移

---

## 二、相对上游的改动与原因

rclone 是命令行工具，不是 Web 应用。本次迁移没有改 rclone 源码，而是增加了一个本地编排层：

1. **自动启动并守护 `rclone rcd`**：选择端口、等待就绪、崩溃自动重启；页面重启按钮可手动重启。
2. **本地目录远端**：rclone 的 local 后端没有“根目录”参数。应用在 rclone 中创建 `type=local`
   的远端，同时把用户选择的根目录记在 SQLite；浏览与同步只在该根目录内解析路径。
3. **任务队列与进度**：同步通过异步 job 执行；后端每秒读取 `job/status` 与按任务分组的
   `core/stats`，整理出字节数、总量、速度、ETA、当前文件与错误数，经 SSE 推送到页面。
4. **限速演示**：任务可带 `bwlimit`（如 `5M`）。开始时调用 `core/bwlimit`，结束后恢复 `off`。
5. **计划任务**：按分钟间隔自动把同步任务加入队列，可随时暂停、立即运行或删除。
6. **历史与错误可追溯**：任务结果落库（默认保留 500 条，可设置）；`/api/errors` 同时汇总
   失败任务和 `rclone.log` 末尾的 ERROR 行。
7. **安全边界**：远端名称白名单校验；浏览/同步/删除的路径 `resolve` 后必须仍在远端根目录内，
   拒绝 `..` 越界；源与目标不能相同或互相包含。
8. **完整体验**：新增六页 UI（概览/浏览/传输/历史/诊断/设置）、文件预览与下载、文件夹管理、
   磁盘用量、配置导出/导入、深色/浅色主题、Toast/确认弹窗/快捷键。

---

## 三、核心功能与验收步骤

> 前置：安装并打开应用，顶部显示“rclone 就绪 · 1.76.0”。

### 1. 新建一个本地目录类型的远端

1. 点击左侧“+ 新建”（或标题栏按钮）。
2. 名称填 `src`，目录填一个绝对路径（例如 `/root/rclone-demo/src`；不存在会自动创建）。
3. 点“创建远端”。左侧出现 `src` 卡片，显示根目录与磁盘用量。
4. 再建一个 `dst`（例如 `/root/rclone-demo/dst`）作为同步目标。

> 后端调用 rclone RC `config/create`（type=local），并写入 `rclone.conf` 与应用数据库。

### 2. 浏览远端的文件和目录

1. 在左侧点选远端，主区域显示文件列表（目录在前），支持面包屑与“上一级”。
2. 点目录进入下一级；文件支持**预览**（文本/图片/PDF）、**下载**、**删除**。
3. 工具栏可**新建文件夹**，或把当前目录“设为源/设为目标”，直接跳到传输页。
4. 列表显示大小、修改时间与目录汇总；顶部显示后端真实路径。

> 后端调用 `operations/list`、`operations/mkdir`、`operations/purge`、`operations/deletefile`，
> 全部限制在远端根目录内。

### 3. 把一个目录同步到另一个远端，进度实时显示

1. 切到“传输”页，选择源/目标远端与路径（可交换）。
2. 模式可选：**镜像同步**（`sync`，删除目标多余文件）或**增量复制**（`copy`，保留目标文件）。
3. 可选填限速（如 `2M`）、包含/排除规则（如 `*.jpg`、`*.tmp`）、勾选“试运行”。
4. 点“开始同步”。当前任务的进度条、百分比、已传输/总量、速度、剩余时间、当前文件、
   速度曲线每秒刷新；顶部导航显示运行+排队数量。
5. 任务进入队列，一次运行一个；可随时“取消”（运行中会二次确认）。完成后历史自动更新。

### 4. 计划任务

1. 在“传输”页点“新建计划”，填写名称、源/目标、间隔（分钟）与启用状态。
2. 列表显示下次运行时间；可**立即运行**、**暂停/启用**、**删除**。
3. 调度器每分钟检查一次，到期自动入队，与手动任务共用同一队列。

### 5. 查看传输历史和出错信息

1. “历史”页列出每次同步：开始时间、状态、模式、源→目标、数据量、耗时。
2. 顶部可按状态筛选（成功/失败/已取消/演练等）；点行或“详情”查看完整字段、错误与 rclone 输出。
3. 失败/取消的任务可“重试”，历史记录可单条删除或一键清空（不影响文件）。
4. “诊断”页汇总任务错误与日志错误行，并提供日志查看、配置导出/导入。

### 6. 诊断与设置

- **诊断**：版本、RC 端口、PID、重启次数、运行时长、数据目录、数据库大小、config dump、
  最近日志（最新在上）、错误列表、重启守护、导出/导入配置。
- **设置**：历史保留条数（50–2000）、进度刷新间隔（500–5000 ms）、默认限速、自动重启、主题。
- **快捷键**：`Alt+1…6` 切换页面，`Alt+N` 新建远端，`Esc` 关闭弹窗。

---

## 四、Agent actions（可调用）

| action | 作用 |
| --- | --- |
| `get_status` | 守护状态、版本、RC 端口、远端、当前任务与队列 |
| `list_remotes` | 列出本地远端与根目录 |
| `create_remote` | 创建 local 远端（`name`、`path`） |
| `update_remote` | 修改远端根目录（`name`、`path`） |
| `delete_remote` | 删除远端（不删除磁盘文件） |
| `browse` | 列出远端某目录（`remote`、`path`） |
| `start_sync` | 入队同步/复制（`mode`、`dryRun`、`bwlimit`、`include`、`exclude`） |
| `get_job` | 某任务的实时进度与错误 |
| `stop_job` | 取消排队或运行中的任务 |
| `retry_job` | 用相同参数重新入队 |
| `delete_job` | 删除一条历史记录 |
| `get_queue` | 当前任务与等待队列 |
| `get_history` | 最近任务（`limit`、`status`） |
| `get_errors` | 失败任务与日志错误行 |
| `get_dashboard` | 汇总统计、近 7 天活动与最近任务 |
| `get_settings` | 读取设置 |
| `update_settings` | 更新设置（省略字段保持不变） |
| `mkdir` | 在远端内新建文件夹 |
| `delete_entry` | 删除远端内的文件或目录 |
| `about_remote` | 远端磁盘用量 |
| `list_schedules` | 计划任务列表 |
| `create_schedule` | 创建计划任务 |
| `delete_schedule` | 删除计划任务 |
| `run_schedule` | 立即运行计划任务 |
| `get_diagnostics` | 守护诊断、数据库大小、配置与日志尾部 |

示例：

```bash
acdev action rclone get_status
echo '{"remote":"src","path":""}' | acdev action rclone browse -
echo '{"srcRemote":"src","dstRemote":"dst","bwlimit":"2M","mode":"copy"}' | acdev action rclone start_sync -
echo '{"id":"job-xxxx"}' | acdev action rclone get_job -
```

---

## 五、构建与运行

```bash
bun install
python3 scripts/fetch-runtime.py   # 下载 rclone v1.76.0 到 public/runtime/
acdev check --platform linux
acdev dev --headless               # 本地开发
acdev build                        # 生成 .acde
acdev install                      # 安装到本机
```

`scripts/fetch-runtime.py` 会从 `downloads.rclone.org` 下载官方 zip，解出 `rclone` 并写
`public/runtime/manifest.json`（版本、大小、sha256）。重复运行会复用缓存。

数据目录：`$HOME/.local/share/acde/apps/rclone/`；删除该目录即可完全重置
（远端、任务历史、计划任务与设置都会清空）。

---

## 六、已知限制

- 运行时只提供 **linux/amd64**（与 Dopame 的运行环境一致）。
- 页面表单只创建 `local` 类型远端；其他 rclone 后端（S3、WebDAV 等）需要扩展表单，
  但底层 RC 与数据模型已经具备能力。
- 同一时间只运行一个任务（避免多任务统计互相干扰）；可取消或等待队列自动推进。
- rclone 对可重试错误会先重试，任务可能在一段时间内保持“同步中 + 错误数”；
  可手动取消或等待重试耗尽。
- “试运行”只统计、不传输文件；受 rclone 自身行为影响，可能会创建空的目标根目录。
- 浏览/同步以运行应用的账号权限为准；没有权限的目录会返回 rclone 的错误信息。
- SSE 适用于应用同源页面；若被代理禁用会退回轮询，功能不受影响。

---

## 七、AI 工具说明

- **TraeCode / Trae AI Agent（DeepSeek-V4.1-Flash）**：环境侦察、RC 接口验证、页面与后端实现、
  运行期调试（acdev eval / action / shot）。
- **acdev 1.2.3**：构建、运行、打包与验收；actions 用 `acdev action` 直接调用验证。

## 八、第三方许可证

见 [THIRD_PARTY_NOTICES.md](./THIRD_PARTY_NOTICES.md)。
