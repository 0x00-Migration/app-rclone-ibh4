/**
 * rclone 同步台 —— Dopame/acde 应用后端
 *
 * 职责：
 *  1. 启动并守护随包的 rclone rcd（远程控制接口，RC）；
 *  2. 用 RC 管理远端：config/create、config/listremotes、operations/list；
 *  3. 用 RC 发起同步（sync/sync，异步 job），轮询 job/status 与 core/stats 回报进度；
 *  4. 持久化任务历史、最近错误和 rclone 日志；
 *  5. 提供页面 API 与 acde:actions。
 */

import { spawn, type ChildProcess } from "node:child_process"
import {
  closeSync,
  existsSync,
  mkdirSync,
  openSync,
  readFileSync,
  renameSync,
  rmSync,
  statSync,
  writeFileSync,
  readSync,
} from "node:fs"
import { homedir } from "node:os"
import { dirname, join, relative, resolve, sep } from "node:path"
import { fileURLToPath } from "node:url"

const HERE = dirname(fileURLToPath(import.meta.url))
const APP_ID = "rclone"
const DATA =
  process.env.RCLONE_DATA_DIR ||
  process.env.ACDE_APP_DATA ||
  join(homedir(), ".local", "share", "acde", "apps", APP_ID)
const CONFIG = join(DATA, "rclone.conf")
const LOG = join(DATA, "rclone.log")
const REMOTES_FILE = join(DATA, "remotes.json")
const HISTORY_FILE = join(DATA, "history.json")
const RC_BASE_PORT = Number(process.env.RCLONE_RC_PORT || 5572)
const STARTED_AT = Date.now()

type Phase = "starting" | "ready" | "error"

type RemoteMeta = {
  name: string
  basePath: string
  createdAt: string
}

type JobStats = {
  bytes: number
  totalBytes: number
  transfers: number
  totalTransfers: number
  errors: number
  speed: number
  eta: number | null
  elapsedTime: number
  lastError: string
  current: string
}

type Job = {
  id: string
  jobId: number | null
  srcFs: string
  dstFs: string
  srcLabel: string
  dstLabel: string
  startedAt: string
  finishedAt?: string
  status: "running" | "success" | "error" | "stopped" | "dry-run"
  dryRun: boolean
  bwlimit?: string
  error?: string
  output?: string[]
  stats?: JobStats
}

type State = {
  phase: Phase
  message: string
  error: string
  rcPort: number
  version: string
  child: ChildProcess | null
  stderr: string[]
}

const state: State = {
  phase: "starting",
  message: "正在启动 rclone…",
  error: "",
  rcPort: 0,
  version: "",
  child: null,
  stderr: [],
}

let remotes: Record<string, RemoteMeta> = {}
let history: Job[] = []
let activeId: string | null = null
let jobSeq = 0

// ---------- 基础工具 ----------

function log(message: string) {
  console.log(`[rclone] ${message}`)
}

function ensureDirs() {
  mkdirSync(DATA, { recursive: true })
  if (!existsSync(CONFIG)) writeFileSync(CONFIG, "")
  // 日志超过 5 MB 时滚动一次，避免无限增长
  try {
    if (existsSync(LOG) && statSync(LOG).size > 5 * 1024 * 1024) {
      rmSync(LOG + ".1", { force: true })
      renameSync(LOG, LOG + ".1")
    }
  } catch {
    // ignore
  }
}

function findRclone(): string | null {
  const candidates = [
    join(HERE, "public", "runtime", "rclone"),
    join(HERE, "..", "web", "runtime", "rclone"),
    join(HERE, "web", "runtime", "rclone"),
    join(HERE, "runtime", "rclone"),
  ]
  for (const candidate of candidates) {
    if (existsSync(candidate)) return resolve(candidate)
  }
  return null
}

function webIndex(): string | null {
  const candidates = [
    join(HERE, "index.html"),
    join(HERE, "..", "web", "index.html"),
    join(HERE, "web", "index.html"),
  ]
  for (const candidate of candidates) {
    if (existsSync(candidate)) return candidate
  }
  return null
}

function readJson<T>(path: string, fallback: T): T {
  try {
    return JSON.parse(readFileSync(path, "utf8")) as T
  } catch {
    return fallback
  }
}

function loadData() {
  remotes = readJson<Record<string, RemoteMeta>>(REMOTES_FILE, {})
  history = readJson<Job[]>(HISTORY_FILE, []).slice(0, 100)
}

function saveRemotes() {
  writeFileSync(REMOTES_FILE, JSON.stringify(remotes, null, 2) + "\n")
}

function saveHistory() {
  writeFileSync(HISTORY_FILE, JSON.stringify(history.slice(0, 100), null, 2) + "\n")
}

function json(data: unknown, status = 200): Response {
  return Response.json(data, { status, headers: { "cache-control": "no-store" } })
}

function expandPath(input: string): string {
  let value = String(input || "").trim()
  if (!value) throw new Error("目录不能为空")
  if (value === "~") value = homedir()
  else if (value.startsWith("~/")) value = join(homedir(), value.slice(2))
  if (!value.startsWith("/")) throw new Error("请填写绝对路径（以 / 开头）")
  return resolve(value)
}

function resolveInside(basePath: string, subPath: string): { abs: string; rel: string } {
  const root = resolve(basePath)
  const abs = resolve(root, subPath || ".")
  if (abs !== root && !abs.startsWith(root + sep)) throw new Error("路径越界")
  const rel = relative(root, abs)
  return { abs, rel: rel === "" ? "" : rel.split(sep).join("/") }
}

// ---------- rclone RC 客户端 ----------

async function rc(method: string, params: Record<string, unknown> = {}, timeoutMs = 15000): Promise<any> {
  if (!state.rcPort) throw new Error("rclone 尚未就绪")
  const response = await fetch(`http://127.0.0.1:${state.rcPort}/${method}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(params),
    signal: AbortSignal.timeout(timeoutMs),
  })
  const text = await response.text()
  let data: any = null
  try {
    data = text ? JSON.parse(text) : {}
  } catch {
    data = null
  }
  if (!response.ok) {
    throw new Error((data && (data.error || data.message)) || `RC ${method} HTTP ${response.status}`)
  }
  if (data && typeof data === "object" && data.error) {
    throw new Error(String(data.error))
  }
  return data ?? {}
}

async function probe(port: number): Promise<string | null> {
  try {
    const response = await fetch(`http://127.0.0.1:${port}/core/version`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: "{}",
      signal: AbortSignal.timeout(1500),
    })
    if (!response.ok) return null
    const data: any = await response.json()
    return typeof data?.version === "string" ? data.version : null
  } catch {
    return null
  }
}

async function waitReady(port: number, timeoutMs: number): Promise<string | null> {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    const version = await probe(port)
    if (version) return version
    await Bun.sleep(250)
  }
  return null
}

async function ensureStarted(): Promise<void> {
  state.phase = "starting"
  state.message = "正在启动 rclone…"
  state.error = ""
  ensureDirs()
  const binary = findRclone()
  if (!binary) {
    throw new Error("缺少随包的 rclone，请先运行 python3 scripts/fetch-runtime.py")
  }
  // 复用已经在跑的 rclone rcd（上次会话留下的）
  for (let port = RC_BASE_PORT; port < RC_BASE_PORT + 12; port++) {
    const version = await probe(port)
    if (version) {
      state.rcPort = port
      state.version = version.replace(/^v/, "")
      state.phase = "ready"
      state.message = "rclone 已就绪（复用现有进程）"
      log(`复用 rclone rcd :${port} ${version}`)
      return
    }
  }
  for (let port = RC_BASE_PORT; port < RC_BASE_PORT + 12; port++) {
    state.message = `正在启动 rclone（端口 ${port}）…`
    const child = spawn(
      binary,
      [
        "rcd",
        "--rc-addr",
        `127.0.0.1:${port}`,
        "--rc-no-auth",
        "--config",
        CONFIG,
        "--log-file",
        LOG,
        "--log-level",
        "INFO",
        "--stats",
        "1s",
      ],
      { stdio: ["ignore", "ignore", "pipe"] },
    )
    state.child = child
    child.stderr?.on("data", (chunk: Buffer) => {
      const text = chunk.toString().trim()
      if (!text) return
      state.stderr.push(text)
      if (state.stderr.length > 20) state.stderr.shift()
      log(`stderr: ${text.slice(0, 300)}`)
    })
    child.on("exit", (code) => {
      if (state.phase === "ready" && state.child === child) {
        state.phase = "error"
        state.error = `rclone 进程退出（code ${code ?? "?"}）：${state.stderr.slice(-2).join(" ")}`
        state.message = "rclone 已停止"
      }
      if (state.child === child) state.child = null
    })
    const version = await waitReady(port, 12000)
    if (version) {
      state.rcPort = port
      state.version = version.replace(/^v/, "")
      state.phase = "ready"
      state.message = "rclone 已就绪"
      log(`rclone rcd 已启动 :${port} ${version}`)
      return
    }
    try {
      child.kill("SIGTERM")
    } catch {
      // ignore
    }
    state.child = null
  }
  throw new Error(`rclone rcd 启动失败：${state.stderr.slice(-2).join(" ") || "端口被占用"}`)
}

// ---------- 业务：远端 ----------

async function listRcloneRemotes(): Promise<string[]> {
  const data = await rc("config/listremotes")
  return Array.isArray(data?.remotes) ? data.remotes : []
}

async function createRemote(input: { name?: string; path?: string }): Promise<RemoteMeta> {
  const name = String(input.name || "").trim()
  if (!/^[A-Za-z0-9_-]{1,40}$/.test(name)) {
    throw new Error("远端名称只能包含字母、数字、下划线和短横线（1–40 位）")
  }
  if (remotes[name]) throw new Error(`远端 ${name} 已存在`)
  const basePath = expandPath(String(input.path || ""))
  mkdirSync(basePath, { recursive: true })
  if (!statSync(basePath).isDirectory()) throw new Error("目标不是目录")
  const existing = await listRcloneRemotes()
  if (existing.includes(name)) throw new Error(`rclone 配置里已有同名远端 ${name}`)
  await rc("config/create", {
    name,
    type: "local",
    parameters: {},
    opt: { nonInteractive: true },
  })
  const meta: RemoteMeta = { name, basePath, createdAt: new Date().toISOString() }
  remotes[name] = meta
  saveRemotes()
  log(`新建本地远端 ${name} -> ${basePath}`)
  return meta
}

async function deleteRemote(name: string): Promise<void> {
  if (!remotes[name]) throw new Error(`未知远端 ${name}`)
  await rc("config/delete", { name }).catch(() => undefined)
  delete remotes[name]
  saveRemotes()
}

function remoteMeta(name: string): RemoteMeta {
  const meta = remotes[name]
  if (!meta) throw new Error(`未知远端 ${name}`)
  return meta
}

async function browse(remoteName: string, subPath: string) {
  const meta = remoteMeta(remoteName)
  const { abs, rel } = resolveInside(meta.basePath, subPath)
  const fs = `${remoteName}:${abs}`
  const data = await rc("operations/list", { fs, remote: "", opt: {} })
  const list: any[] = Array.isArray(data?.list) ? data.list : []
  const entries = list
    .map((item) => {
      const full = String(item.Path || "")
      let child = String(item.Name || "")
      if (full.startsWith(abs)) child = full.slice(abs.length).replace(/^\/+/, "")
      return {
        name: item.Name || child,
        path: rel ? `${rel}/${child}` : child,
        isDir: Boolean(item.IsDir),
        size: Number(item.Size || 0),
        modTime: item.ModTime || "",
        mimeType: item.MimeType || "",
      }
    })
    .filter((item) => item.name)
    .sort((a, b) => (a.isDir === b.isDir ? a.name.localeCompare(b.name) : a.isDir ? -1 : 1))
  return {
    remote: remoteName,
    path: rel,
    absPath: abs,
    entries,
  }
}

// ---------- 业务：同步 ----------

function pickStats(raw: any): JobStats {
  const transferring = Array.isArray(raw?.transferring) ? raw.transferring : []
  return {
    bytes: Number(raw?.bytes || 0),
    totalBytes: Number(raw?.totalBytes || 0),
    transfers: Number(raw?.transfers || 0),
    totalTransfers: Number(raw?.totalTransfers || 0),
    errors: Number(raw?.errors || 0),
    speed: Number(raw?.speed || 0),
    eta: raw?.eta === null || raw?.eta === undefined ? null : Number(raw.eta),
    elapsedTime: Number(raw?.elapsedTime || 0),
    lastError: String(raw?.lastError || ""),
    current: transferring.length ? String(transferring[0]?.name || "") : "",
  }
}

function progressOf(job: Job) {
  const stats = job.stats
  if (!stats) return { percent: job.status === "running" ? 0 : 100, bytes: 0, totalBytes: 0, speed: 0, eta: null, errors: 0, current: "", elapsedTime: 0, lastError: "" }
  let percent = 0
  if (stats.totalBytes > 0) percent = Math.min(100, (stats.bytes / stats.totalBytes) * 100)
  else if (job.status !== "running") percent = 100
  return {
    percent: Math.round(percent * 10) / 10,
    bytes: stats.bytes,
    totalBytes: stats.totalBytes,
    speed: stats.speed,
    eta: stats.eta,
    errors: stats.errors,
    current: stats.current,
    elapsedTime: stats.elapsedTime,
    lastError: stats.lastError,
  }
}

function jobView(job: Job) {
  return { ...job, progress: progressOf(job) }
}

async function liveStats(job: Job): Promise<JobStats | null> {
  try {
    const raw = await rc("core/stats")
    return pickStats(raw)
  } catch {
    return null
  }
}

function findJob(id: string): Job | undefined {
  return history.find((item) => item.id === id)
}

async function startSync(input: {
  srcRemote?: string
  srcPath?: string
  dstRemote?: string
  dstPath?: string
  dryRun?: boolean
  bwlimit?: string
}): Promise<Job> {
  if (state.phase !== "ready") throw new Error("rclone 尚未就绪")
  if (activeId) throw new Error("已有同步任务在运行，请等待完成或先取消")
  const srcName = String(input.srcRemote || "")
  const dstName = String(input.dstRemote || "")
  const srcMeta = remoteMeta(srcName)
  const dstMeta = remoteMeta(dstName)
  const src = resolveInside(srcMeta.basePath, String(input.srcPath || ""))
  const dst = resolveInside(dstMeta.basePath, String(input.dstPath || ""))
  if (src.abs === dst.abs) throw new Error("源目录和目标目录不能相同")
  if (dst.abs.startsWith(src.abs + sep) || src.abs.startsWith(dst.abs + sep)) {
    throw new Error("源目录和目标目录不能互相包含")
  }
  if (!existsSync(src.abs) || !statSync(src.abs).isDirectory()) throw new Error("源目录不存在")
  mkdirSync(dst.abs, { recursive: true })
  const dryRun = Boolean(input.dryRun)
  const id = `job-${Date.now().toString(36)}-${++jobSeq}`
  const srcFs = `${srcName}:${src.abs}`
  const dstFs = `${dstName}:${dst.abs}`
  const params: Record<string, unknown> = {
    srcFs,
    dstFs,
    _async: true,
    _group: id,
  }
  if (dryRun) params.dryRun = true
  const bwlimit = String(input.bwlimit || "").trim()
  if (bwlimit && !/^(\d+(\.\d+)?[kKmMgG]?|off|0)$/.test(bwlimit)) throw new Error("限速格式不正确，例如 5M、500K")
  if (bwlimit) await rc("core/bwlimit", { rate: bwlimit })
  const started = await rc("sync/sync", params)
  const jobId = Number(started?.jobid)
  if (!Number.isFinite(jobId)) throw new Error("rclone 未返回 jobid")
  const job: Job = {
    id,
    jobId,
    srcFs,
    dstFs,
    srcLabel: `${srcName}:${src.rel || "/"}`,
    dstLabel: `${dstName}:${dst.rel || "/"}`,
    startedAt: new Date().toISOString(),
    status: "running",
    dryRun,
    bwlimit: bwlimit || undefined,
  }
  history.unshift(job)
  history = history.slice(0, 100)
  activeId = id
  saveHistory()
  log(`开始同步 ${job.srcLabel} -> ${job.dstLabel} (job ${jobId}${dryRun ? ", dry-run" : ""})`)
  return job
}

async function stopJob(id: string): Promise<Job> {
  const job = findJob(id)
  if (!job) throw new Error("任务不存在")
  if (job.jobId !== null && job.status === "running") {
    await rc("job/stop", { jobid: job.jobId }).catch(() => undefined)
    job.status = "stopped"
    job.finishedAt = new Date().toISOString()
    job.error = job.error || "已手动取消"
    if (activeId === id) activeId = null
    if (job.bwlimit) await rc("core/bwlimit", { rate: "off" }).catch(() => undefined)
    saveHistory()
  }
  return job
}

// 后台轮询：把运行中任务的最终状态写进历史
async function watchJobs() {
  if (!activeId) return
  const job = findJob(activeId)
  if (!job || job.jobId === null) return
  try {
    const status = await rc("job/status", { jobid: job.jobId })
    const stats = await liveStats(job)
    if (stats) job.stats = stats
    if (status?.finished) {
      job.finishedAt = new Date().toISOString()
      job.output = Array.isArray(status.output) ? status.output.slice(-20) : []
      if (status.success) {
        job.status = job.dryRun ? "dry-run" : "success"
        job.error = ""
      } else {
        job.status = "error"
        job.error = String(status.error || stats?.lastError || "同步失败")
      }
      activeId = null
      if (job.bwlimit) await rc("core/bwlimit", { rate: "off" }).catch(() => undefined)
      saveHistory()
      log(`同步结束 ${job.id} ${job.status}${job.error ? ` ${job.error}` : ""}`)
    }
  } catch (error) {
    // job/status 查询失败时不要立刻判死，等待 rclone 恢复
    log(`轮询任务失败 ${job.id}: ${error instanceof Error ? error.message : String(error)}`)
  }
}

// ---------- 历史与错误 ----------

function listHistory(limit = 30) {
  return history.slice(0, limit).map(jobView)
}

function tailErrors(limit = 30) {
  const result: { time: string; message: string }[] = []
  try {
    if (existsSync(LOG)) {
      const size = statSync(LOG).size
      const length = Math.min(size, 256 * 1024)
      const buffer = Buffer.alloc(length)
      const fd = openSync(LOG, "r")
      readSync(fd, buffer, 0, length, size - length)
      closeSync(fd)
      const lines = buffer.toString("utf8").split("\n")
      for (const line of lines) {
        if (!/ERROR|Failed|failed|error/i.test(line)) continue
        const trimmed = line.trim()
        if (!trimmed) continue
        result.push({ time: "", message: trimmed.slice(0, 500) })
        if (result.length > limit) result.shift()
      }
    }
  } catch {
    // ignore
  }
  const fromHistory = history
    .filter((job) => job.status === "error" && job.error)
    .slice(0, 10)
    .map((job) => ({
      time: job.finishedAt || job.startedAt,
      message: `${job.srcLabel} → ${job.dstLabel}: ${job.error}`,
    }))
  const merged = [...fromHistory, ...result]
  return merged.slice(-limit)
}

// ---------- 页面 API ----------

async function statusPayload() {
  let active = null
  if (activeId && state.phase === "ready") {
    const job = findJob(activeId)
    if (job) {
      const stats = await liveStats(job)
      if (stats) job.stats = stats
      active = jobView(job)
    }
  }
  return {
    phase: state.phase,
    ready: state.phase === "ready",
    message: state.message,
    error: state.error,
    version: state.version,
    rcPort: state.rcPort,
    elapsedMs: Date.now() - STARTED_AT,
    dataDir: DATA,
    remotes: Object.values(remotes),
    active,
    rcloneBinary: findRclone() || "",
  }
}

async function runAction(name: string, args: Record<string, unknown>): Promise<unknown> {
  switch (name) {
    case "get_status":
      return await statusPayload()
    case "list_remotes":
      return { remotes: Object.values(remotes) }
    case "create_remote":
      return await createRemote({ name: String(args.name || ""), path: String(args.path || "") })
    case "browse":
      return await browse(String(args.remote || ""), String(args.path || ""))
    case "start_sync":
      return await startSync({
        srcRemote: String(args.srcRemote || ""),
        srcPath: String(args.srcPath || ""),
        dstRemote: String(args.dstRemote || ""),
        dstPath: String(args.dstPath || ""),
        dryRun: Boolean(args.dryRun),
        bwlimit: String(args.bwlimit || ""),
      })
    case "get_job": {
      const job = findJob(String(args.id || ""))
      if (!job) throw new Error("任务不存在")
      const stats = await liveStats(job)
      if (stats) job.stats = stats
      return jobView(job)
    }
    case "get_history":
      return { jobs: listHistory(Number(args.limit || 30)) }
    default:
      throw new Error(`未知 action: ${name}`)
  }
}

async function handleApi(request: Request, url: URL): Promise<Response | null> {
  const path = url.pathname
  if (!path.startsWith("/api/")) return null
  try {
    if (path === "/api/status" && request.method === "GET") {
      return json(await statusPayload())
    }
    if (path === "/api/restart" && request.method === "POST") {
      void ensureStarted().catch((error) => {
        state.phase = "error"
        state.error = error instanceof Error ? error.message : String(error)
        state.message = "rclone 启动失败"
      })
      return json({ ok: true })
    }
    if (path === "/api/remotes" && request.method === "GET") {
      return json({ remotes: Object.values(remotes) })
    }
    if (path === "/api/remotes" && request.method === "POST") {
      const body = (await request.json()) as Record<string, unknown>
      return json(await createRemote({ name: String(body.name || ""), path: String(body.path || "") }))
    }
    if (path.startsWith("/api/remotes/") && request.method === "DELETE") {
      const name = decodeURIComponent(path.slice("/api/remotes/".length))
      await deleteRemote(name)
      return json({ ok: true })
    }
    if (path === "/api/browse" && request.method === "GET") {
      const remote = url.searchParams.get("remote") || ""
      const sub = url.searchParams.get("path") || ""
      return json(await browse(remote, sub))
    }
    if (path === "/api/sync" && request.method === "POST") {
      const body = (await request.json()) as Record<string, unknown>
      return json(await startSync({
        srcRemote: String(body.srcRemote || ""),
        srcPath: String(body.srcPath || ""),
        dstRemote: String(body.dstRemote || ""),
        dstPath: String(body.dstPath || ""),
        dryRun: Boolean(body.dryRun),
        bwlimit: String(body.bwlimit || ""),
      }))
    }
    if (path === "/api/jobs" && request.method === "GET") {
      return json({ jobs: listHistory(30), active: activeId })
    }
    if (path.startsWith("/api/jobs/") && path.endsWith("/stop") && request.method === "POST") {
      const id = path.slice("/api/jobs/".length, -"/stop".length)
      return json(await stopJob(id))
    }
    if (path.startsWith("/api/jobs/") && request.method === "GET") {
      const id = decodeURIComponent(path.slice("/api/jobs/".length))
      const job = findJob(id)
      if (!job) return json({ error: "任务不存在" }, 404)
      const stats = await liveStats(job)
      if (stats) job.stats = stats
      return json(jobView(job))
    }
    if (path === "/api/history" && request.method === "GET") {
      return json({ jobs: listHistory(100) })
    }
    if (path === "/api/errors" && request.method === "GET") {
      return json({ errors: tailErrors(30) })
    }
    if (path === "/api/action" && request.method === "POST") {
      const body = (await request.json()) as { name?: string; args?: Record<string, unknown> }
      if (!body?.name) return json({ error: "缺少 action 名称" }, 400)
      try {
        const result = await runAction(body.name, body.args || {})
        return json({ ok: true, result })
      } catch (error) {
        return json({ ok: false, error: error instanceof Error ? error.message : String(error) }, 400)
      }
    }
    return json({ error: "Not found" }, 404)
  } catch (error) {
    return json({ error: error instanceof Error ? error.message : String(error) }, 400)
  }
}

function serveIndex(): Response {
  const index = webIndex()
  if (!index) return new Response("index.html not found", { status: 500 })
  return new Response(Bun.file(index), {
    headers: { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" },
  })
}

async function handle(request: Request): Promise<Response> {
  const url = new URL(request.url)
  const api = await handleApi(request, url)
  if (api) return api
  if (request.method !== "GET" && request.method !== "HEAD") {
    return new Response("Method not allowed", { status: 405 })
  }
  if (url.pathname === "/" || url.pathname === "/index.html" || !/\.[a-z0-9]+$/i.test(url.pathname)) {
    return serveIndex()
  }
  if (url.pathname === "/icon.svg") {
    const icon = join(HERE, "icon.svg")
    if (existsSync(icon)) return new Response(Bun.file(icon), { headers: { "content-type": "image/svg+xml" } })
  }
  return new Response("Not found", { status: 404 })
}

// ---------- 启动 ----------

loadData()
void ensureStarted().catch((error) => {
  state.phase = "error"
  state.error = error instanceof Error ? error.message : String(error)
  state.message = "rclone 启动失败"
  log(state.error)
})

setInterval(() => {
  void watchJobs()
}, 1000)

process.on("SIGTERM", () => {
  try {
    state.child?.kill("SIGTERM")
  } catch {
    // ignore
  }
  process.exit(0)
})

process.on("SIGINT", () => {
  try {
    state.child?.kill("SIGTERM")
  } catch {
    // ignore
  }
  process.exit(0)
})

export default {
  fetch: handle,
}
