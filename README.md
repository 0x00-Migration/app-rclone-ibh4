# rclone 同步台（Dopame 迁移版）

把 **rclone v1.76.0**（MIT）搬进 Dopame：后端用 rclone 的远程控制接口（RC，`rclone rcd`）
管理远端、浏览目录、发起同步并实时回报进度；rclone 二进制随应用一起打包，不需要用户另行安装。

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
| 应用后端 | Bun (`server.ts`) | 启动/守护 `rclone rcd`，代理 RC，维护历史与错误 |
| 页面 | `index.html` | 本地目录远端管理、浏览、同步进度、历史与错误 |

```mermaid
flowchart LR
  U[页面 index.html] -- /api/* --> S[server.ts :3000]
  S -- RC HTTP --> R[rclone rcd 127.0.0.1:5572]
  R -- config/create --> C[(rclone.conf)]
  R -- sync/sync --> F1[源目录]
  R -- sync/sync --> F2[目标目录]
  S -- job/status + core/stats --> R
  S --> H[(history.json)]
  R --> L[(rclone.log)]
  S -- /api/errors --> L
```

- **启动**：后端在应用数据目录准备 `rclone.conf` / `rclone.log`，用随机可用端口段
  （默认从 `5572` 开始）启动 `rclone rcd --rc-no-auth`；已有进程会直接复用。
- **通信**：页面只访问应用后端（同源 `/api/*`）；后端通过 `127.0.0.1:<rcPort>` 调 rclone RC。
- **数据**：`$HOME/.local/share/acde/apps/rclone/`
  - `remotes.json`：远端名称 → 本地根目录（浏览/同步被限制在根目录内）
  - `history.json`：最近 100 条同步任务
  - `rclone.conf` / `rclone.log`：rclone 自己的配置与日志

---

## 二、相对上游的改动与原因

rclone 是命令行工具，不是 Web 应用。本次迁移没有改 rclone 源码，而是增加了一个本地编排层：

1. **自动启动 `rclone rcd`**：Dopame 应用需要“安装即用”，所以由应用后端负责找到随包二进制、
   选择端口、启动并守护 RC 服务；退出时停止子进程。
2. **本地目录远端**：rclone 的 local 后端没有“根目录”参数。应用在 rclone 里创建 `type=local`
   的远端，同时把用户选择的根目录记在 `remotes.json`；浏览与同步都只在这个根目录内解析路径，
   既符合“本地目录类型远端”的语义，也避免误操作到整个文件系统。
3. **进度回报**：同步用 `sync/sync` 异步 job；后端每秒轮询 `job/status` 与 `core/stats`，
   把字节数、总字节、速度、ETA、当前文件和错误数整理成页面需要的结构；任务结束后落盘到历史。
4. **限速演示**：页面可选 `bwlimit`（如 `5M`）。后端在任务开始时调用 `core/bwlimit`，
   结束后恢复 `off`，让本地盘同步也能清楚看到实时进度。
5. **错误可追溯**：任务失败时记录 `job/status` 的 error；`/api/errors` 还会读取 `rclone.log`
   末尾的 ERROR 行，页面“错误”标签页可直接查看。
6. **安全边界**：远端名称做白名单校验；浏览/同步的路径会做 `resolve` 并检查是否仍在远端根目录内，
   拒绝 `..` 越界；源/目标不能相同或互相包含。

---

## 三、核心功能与验收步骤

> 前置：安装并打开应用，顶部显示“RC 已连接 / rclone v1.76.0”。

### 1. 新建一个本地目录类型的远端

1. 点击左侧“+ 新建”。
2. 名称填 `src`，目录填一个绝对路径（例如 `/root/rclone-demo/src`；不存在会自动创建）。
3. 点“创建远端”。左侧出现 `src` 卡片，标签为 `local`，下方显示根目录。
4. 再建一个 `dst`（例如 `/root/rclone-demo/dst`）作为同步目标。

> 后端实际调用 rclone RC `config/create`（type=local），并写入 `rclone.conf`。

### 2. 浏览远端的文件和目录

1. 在左侧点选一个远端，主区域显示文件列表（目录在前）。
2. 点目录行进入下一级；用“上一级”或面包屑返回。
3. 列表显示大小与修改时间；底部显示后端真实路径。

> 后端调用 `operations/list`，只列出远端根目录内的条目。

### 3. 把一个目录同步到另一个远端，进度实时显示

1. 切到“同步”标签页。
2. 源远端选 `src`，目标远端选 `dst`；目录留空表示根目录。
3. 可选：限速填 `2M`（方便观察进度）。
4. 点“开始同步”。进度条、百分比、已传输/总量、速度、剩余时间、当前文件每秒刷新。
5. 完成后状态变为“完成”，目标目录出现与源一致的文件（`rclone sync` 会删除目标多余文件）。
6. 运行中可点“取消任务”，任务标记为“已取消”。

### 4. 查看传输历史和出错信息

1. “历史”标签页列出每次同步：开始时间、源→目标、状态、传输量、耗时、错误摘要。
2. 点一行展开详情（含错误与 rclone 输出）。
3. “错误”标签页汇总失败任务与 `rclone.log` 中的 ERROR 行；点“刷新”可重新拉取。
4. 想复现错误：把目标远端指向只读目录（例如 `/sys/kernel`），同步会失败并出现在错误页。

---

## 四、Agent actions（可调用）

| action | 作用 |
| --- | --- |
| `get_status` | rclone 版本、RC 端口、数据目录、远端列表 |
| `list_remotes` | 列出本地远端与根目录 |
| `create_remote` | 创建 local 远端（`name`、`path`） |
| `browse` | 列出远端某目录（`remote`、`path`） |
| `start_sync` | 发起同步（`srcRemote`、`srcPath`、`dstRemote`、`dstPath`、`dryRun`、`bwlimit`） |
| `get_job` | 某个任务的实时进度与错误 |
| `get_history` | 最近任务历史 |

示例：

```bash
acdev action rclone get_status
echo '{"remote":"src","path":""}' | acdev action rclone browse -
echo '{"srcRemote":"src","dstRemote":"dst","bwlimit":"2M"}' | acdev action rclone start_sync -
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

数据目录：`$HOME/.local/share/acde/apps/rclone/`；删除该目录即可完全重置（远端与历史都会清空）。

---

## 六、已知限制

- 运行时只提供 **linux/amd64**（与 Dopame 的运行环境一致）。
- 页面只支持创建 `local` 类型远端；其他 rclone 后端（S3、WebDAV 等）需要扩展表单，
  但底层 RC 已具备能力。
- 同一时间只允许一个同步任务（避免 `core/stats` 全局统计混在一起）；可在运行中取消。
- rclone 默认会重试失败操作，某些错误任务会先显示“同步中 + 错误数”，重试耗尽后才落到“失败”；
  可随时手动取消。
- 浏览/同步以运行应用的账号权限为准；没有权限的目录会返回 rclone 的错误信息。

---

## 七、AI 工具说明

- **TraeCode / Trae AI Agent（DeepSeek-V4.1-Flash）**：环境侦察、RC 接口验证、页面与后端实现、
  运行期调试（acdev eval / action / shot）。
- **acdev 1.2.3**：构建、运行、打包与验收；actions 用 `acdev action` 直接调用验证。

## 八、第三方许可证

见 [THIRD_PARTY_NOTICES.md](./THIRD_PARTY_NOTICES.md)。
