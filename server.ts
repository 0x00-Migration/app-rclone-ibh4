/**
 * rclone 同步台 —— Dopame/acde 应用后端
 *
 * 职责：
 *  1. 启动、守护并自动恢复随包的 rclone rcd（远程控制接口，RC）；
 *  2. 用 RC 管理远端、浏览/预览/删除文件、发起同步或复制任务；
 *  3. 任务队列：一次运行一个任务，其余排队，支持取消、重试与计划任务；
 *  4. SQLite 持久化远端、任务、计划、设置，并兼容旧的 JSON 数据；
 *  5. 通过 SSE 向页面推送实时进度，同时保留 /api/status 轮询兜底；
 *  6. 提供页面 API 与 acde:actions。
 */

import { spawn, type ChildProcess } from "node:child_process"
import {
  closeSync,
  existsSync,
  mkdirSync,
  openSync,
  readFileSync,
  readSync,
  renameSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs"
import { homedir } from "node:os"
import { dirname, extname, join, relative, resolve, sep } from "node:path"
import { fileURLToPath } from "node:url"
import { Database } from "bun:sqlite"

const HERE = dirname(fileURLToPath(import.meta.url))
const APP_ID = "rclone"
const DATA =
  process.env.RCLONE_DATA_DIR ||
  process.env.ACDE_APP_DATA ||
  join(homedir(), ".local", "share", "acde", "apps", APP_ID)
const CONFIG = join(DATA, "rclone.conf")
const LOG = join(DATA, "rclone.log")
const DB_FILE = join(DATA, "app.db")
const LEGACY_REMOTES = join(DATA, "remotes.json")
const LEGACY_HISTORY = join(DATA, "history.json")
const RC_BASE_PORT = Number(process.env.RCLONE_RC_PORT || 5572)
const STARTED_AT = Date.now()
const MAX_HISTORY = 500

type Phase = "starting" | "ready" | "error"

type RemoteMeta = {
  name: string
  basePath: string
  createdAt: string
  updatedAt?: string
}

type Settings = {
  historyLimit: number
  statsIntervalMs: number
  defaultBwlimit: string
  autoRestart: boolean
  theme: string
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

type JobStatus = "queued" | "running" | "success" | "error" | "stopped" | "dry-run"

type Job = {
  id: string
  jobId: number | null
  srcRemote: string
  srcPath: string
  dstRemote: string
  dstPath: string
  srcFs: string
  dstFs: string
  srcLabel: string
  dstLabel: string
  mode: "sync" | "copy"
  dryRun: boolean
  bwlimit?: string
  include?: string
  exclude?: string
  status: JobStatus
  queuePos: number
  createdAt: string
  startedAt?: string
  finishedAt?: string
  error?: string
  output?: string[]
  stats?: JobStats
}

type Schedule = {
  id: string
  name: string
  srcRemote: string
  srcPath: string
  dstRemote: string
  dstPath: string
  mode: "sync" | "copy"
  dryRun: boolean
  bwlimit?: string
  include?: string
  exclude?: string
  intervalMinutes: number
  enabled: boolean
  lastRunAt?: string
  nextRunAt?: string
  createdAt: string
}

type State = {
  phase: Phase
  message: string
  error: string
  rcPort: number
  version: string
  child: ChildProcess | null
  pid: number | null
  stderr: string[]
  failures: number
  restarts: number
  startedAt: number
  shuttingDown: boolean
}

const state: State = {
  phase: "starting",
  message: "正在启动 rclone…",
  error: "",
  rcPort: 0,
  version: "",
  child: null,
  pid: null,
  stderr: [],
  failures: 0,
  restarts: 0,
  startedAt: 0,
  shuttingDown: false,
}

// ---------- 基础工具 ----------

function log(message: string) {
  console.log(`[rclone] ${message}`)
}

function nowIso() {
  return new Date().toISOString()
}

function json(data: unknown, status = 200): Response {
  return Response.json(data, {
    status,
    headers: { "cache-control": "no-store", "access-control-allow-origin": "*" },
  })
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

function safeName(value: string, label: string): string {
  const name = String(value || "").trim()
  if (!name) throw new Error(`${label}不能为空`)
  if (name.includes("/") || name.includes("\\") || name === "." || name === "..") {
    throw new Error(`${label}不能包含路径分隔符`)
  }
  if (name.length > 120) throw new Error(`${label}过长`)
  return name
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

function guessMime(path: string): string {
  const ext = extname(path).toLowerCase()
  const types: Record<string, string> = {
    ".txt": "text/plain; charset=utf-8",
    ".md": "text/markdown; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".csv": "text/csv; charset=utf-8",
    ".log": "text/plain; charset=utf-8",
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".ts": "text/plain; charset=utf-8",
    ".xml": "application/xml; charset=utf-8",
    ".yml": "text/yaml; charset=utf-8",
    ".yaml": "text/yaml; charset=utf-8",
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".gif": "image/gif",
    ".webp": "image/webp",
    ".svg": "image/svg+xml",
    ".pdf": "application/pdf",
    ".zip": "application/zip",
    ".mp3": "audio/mpeg",
    ".mp4": "video/mp4",
  }
  return types[ext] || "application/octet-stream"
}

function ensureDirs() {
  mkdirSync(DATA, { recursive: true })
  if (!existsSync(CONFIG)) writeFileSync(CONFIG, "")
  try {
    if (existsSync(LOG) && statSync(LOG).size > 5 * 1024 * 1024) {
      rmSync(LOG + ".1", { force: true })
      renameSync(LOG, LOG + ".1")
    }
  } catch {
    // ignore
  }
}

// ---------- SQLite 数据层 ----------

ensureDirs()
const db = new Database(DB_FILE, { create: true })
db.exec("PRAGMA journal_mode = WAL")
db.exec("PRAGMA synchronous = NORMAL")
db.exec(`
  CREATE TABLE IF NOT EXISTS remotes (
    name TEXT PRIMARY KEY,
    base_path TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT
  );
  CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    job_id INTEGER,
    src_remote TEXT NOT NULL,
    src_path TEXT NOT NULL,
    dst_remote TEXT NOT NULL,
    dst_path TEXT NOT NULL,
    src_fs TEXT NOT NULL,
    dst_fs TEXT NOT NULL,
    src_label TEXT NOT NULL,
    dst_label TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'sync',
    dry_run INTEGER NOT NULL DEFAULT 0,
    bwlimit TEXT,
    include TEXT,
    exclude TEXT,
    status TEXT NOT NULL,
    error TEXT,
    output TEXT,
    stats TEXT,
    queue_pos INTEGER NOT NULL DEFAULT 0,
    bytes INTEGER NOT NULL DEFAULT 0,
    total_bytes INTEGER NOT NULL DEFAULT 0,
    transfers INTEGER NOT NULL DEFAULT 0,
    total_transfers INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT
  );
  CREATE INDEX IF NOT EXISTS jobs_status_idx ON jobs(status, queue_pos, created_at);
  CREATE INDEX IF NOT EXISTS jobs_created_idx ON jobs(created_at DESC);
  CREATE TABLE IF NOT EXISTS schedules (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    src_remote TEXT NOT NULL,
    src_path TEXT NOT NULL,
    dst_remote TEXT NOT NULL,
    dst_path TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'sync',
    dry_run INTEGER NOT NULL DEFAULT 0,
    bwlimit TEXT,
    include TEXT,
    exclude TEXT,
    interval_minutes INTEGER NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    last_run_at TEXT,
    next_run_at TEXT,
    created_at TEXT NOT NULL
  );
  CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
  );
`)

type RemoteRow = {
  name: string
  base_path: string
  created_at: string
  updated_at: string | null
}

type JobRow = {
  id: string
  job_id: number | null
  src_remote: string
  src_path: string
  dst_remote: string
  dst_path: string
  src_fs: string
  dst_fs: string
  src_label: string
  dst_label: string
  mode: string
  dry_run: number
  bwlimit: string | null
  include: string | null
  exclude: string | null
  status: string
  error: string | null
  output: string | null
  stats: string | null
  queue_pos: number
  bytes: number
  total_bytes: number
  transfers: number
  total_transfers: number
  created_at: string
  started_at: string | null
  finished_at: string | null
}

type ScheduleRow = {
  id: string
  name: string
  src_remote: string
  src_path: string
  dst_remote: string
  dst_path: string
  mode: string
  dry_run: number
  bwlimit: string | null
  include: string | null
  exclude: string | null
  interval_minutes: number
  enabled: number
  last_run_at: string | null
  next_run_at: string | null
  created_at: string
}

const DEFAULT_SETTINGS: Settings = {
  historyLimit: MAX_HISTORY,
  statsIntervalMs: 1000,
  defaultBwlimit: "",
  autoRestart: true,
  theme: "dark",
}

let settings: Settings = { ...DEFAULT_SETTINGS }

function decodeRemote(row: RemoteRow): RemoteMeta {
  return {
    name: row.name,
    basePath: row.base_path,
    createdAt: row.created_at,
    updatedAt: row.updated_at || undefined,
  }
}

function decodeJob(row: JobRow): Job {
  let stats: JobStats | undefined
  let output: string[] | undefined
  try {
    stats = row.stats ? (JSON.parse(row.stats) as JobStats) : undefined
  } catch {
    stats = undefined
  }
  try {
    output = row.output ? (JSON.parse(row.output) as string[]) : undefined
  } catch {
    output = undefined
  }
  return {
    id: row.id,
    jobId: row.job_id,
    srcRemote: row.src_remote,
    srcPath: row.src_path,
    dstRemote: row.dst_remote,
    dstPath: row.dst_path,
    srcFs: row.src_fs,
    dstFs: row.dst_fs,
    srcLabel: row.src_label,
    dstLabel: row.dst_label,
    mode: row.mode === "copy" ? "copy" : "sync",
    dryRun: Boolean(row.dry_run),
    bwlimit: row.bwlimit || undefined,
    include: row.include || undefined,
    exclude: row.exclude || undefined,
    status: row.status as JobStatus,
    queuePos: row.queue_pos,
    createdAt: row.created_at,
    startedAt: row.started_at || undefined,
    finishedAt: row.finished_at || undefined,
    error: row.error || undefined,
    output,
    stats,
  }
}

function decodeSchedule(row: ScheduleRow): Schedule {
  return {
    id: row.id,
    name: row.name,
    srcRemote: row.src_remote,
    srcPath: row.src_path,
    dstRemote: row.dst_remote,
    dstPath: row.dst_path,
    mode: row.mode === "copy" ? "copy" : "sync",
    dryRun: Boolean(row.dry_run),
    bwlimit: row.bwlimit || undefined,
    include: row.include || undefined,
    exclude: row.exclude || undefined,
    intervalMinutes: row.interval_minutes,
    enabled: Boolean(row.enabled),
    lastRunAt: row.last_run_at || undefined,
    nextRunAt: row.next_run_at || undefined,
    createdAt: row.created_at,
  }
}

function dbListRemotes(): RemoteMeta[] {
  const rows = db.query("SELECT * FROM remotes ORDER BY created_at ASC").all() as RemoteRow[]
  return rows.map(decodeRemote)
}

function dbGetRemote(name: string): RemoteMeta | null {
  const row = db.query("SELECT * FROM remotes WHERE name = ?").get(name) as RemoteRow | null
  return row ? decodeRemote(row) : null
}

function dbPutRemote(meta: RemoteMeta) {
  db.run(
    `INSERT INTO remotes (name, base_path, created_at, updated_at) VALUES (?, ?, ?, ?)
     ON CONFLICT(name) DO UPDATE SET base_path = excluded.base_path, updated_at = excluded.updated_at`,
    meta.name,
    meta.basePath,
    meta.createdAt,
    meta.updatedAt || null,
  )
}

function dbDeleteRemote(name: string) {
  db.run("DELETE FROM remotes WHERE name = ?", name)
}

function dbGetSettings(): Settings {
  const rows = db.query("SELECT key, value FROM settings").all() as { key: string; value: string }[]
  const next: Settings = { ...DEFAULT_SETTINGS }
  for (const row of rows) {
    try {
      const value = JSON.parse(row.value)
      if (row.key === "historyLimit") next.historyLimit = Number(value)
      else if (row.key === "statsIntervalMs") next.statsIntervalMs = Number(value)
      else if (row.key === "defaultBwlimit") next.defaultBwlimit = String(value)
      else if (row.key === "autoRestart") next.autoRestart = Boolean(value)
      else if (row.key === "theme") next.theme = String(value)
    } catch {
      // ignore malformed value
    }
  }
  next.historyLimit = Math.min(2000, Math.max(50, Math.round(next.historyLimit) || MAX_HISTORY))
  next.statsIntervalMs = Math.min(5000, Math.max(500, Math.round(next.statsIntervalMs) || 1000))
  if (!["dark", "light", "auto"].includes(next.theme)) next.theme = "dark"
  return next
}

function dbSaveSettings(patch: Partial<Settings>): Settings {
  const merged: Settings = { ...settings, ...patch }
  merged.historyLimit = Math.min(2000, Math.max(50, Math.round(merged.historyLimit) || MAX_HISTORY))
  merged.statsIntervalMs = Math.min(5000, Math.max(500, Math.round(merged.statsIntervalMs) || 1000))
  merged.defaultBwlimit = String(merged.defaultBwlimit || "").trim()
  merged.autoRestart = Boolean(merged.autoRestart)
  if (!["dark", "light", "auto"].includes(merged.theme)) merged.theme = "dark"
  for (const key of Object.keys(merged) as (keyof Settings)[]) {
    db.run(
      "INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
      key,
      JSON.stringify(merged[key]),
    )
  }
  settings = merged
  return settings
}

function dbInsertJob(job: Job) {
  db.run(
    `INSERT INTO jobs (
       id, job_id, src_remote, src_path, dst_remote, dst_path, src_fs, dst_fs,
       src_label, dst_label, mode, dry_run, bwlimit, include, exclude, status,
       error, output, stats, queue_pos, bytes, total_bytes, transfers, total_transfers,
       created_at, started_at, finished_at
     ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
     ON CONFLICT(id) DO UPDATE SET
       job_id = excluded.job_id, status = excluded.status, error = excluded.error,
       output = excluded.output, stats = excluded.stats, queue_pos = excluded.queue_pos,
       bytes = excluded.bytes, total_bytes = excluded.total_bytes,
       transfers = excluded.transfers, total_transfers = excluded.total_transfers,
       started_at = excluded.started_at, finished_at = excluded.finished_at`,
    job.id,
    job.jobId,
    job.srcRemote,
    job.srcPath,
    job.dstRemote,
    job.dstPath,
    job.srcFs,
    job.dstFs,
    job.srcLabel,
    job.dstLabel,
    job.mode,
    job.dryRun ? 1 : 0,
    job.bwlimit || null,
    job.include || null,
    job.exclude || null,
    job.status,
    job.error || null,
    job.output ? JSON.stringify(job.output) : null,
    job.stats ? JSON.stringify(job.stats) : null,
    job.queuePos,
    Number(job.stats?.bytes || 0),
    Number(job.stats?.totalBytes || 0),
    Number(job.stats?.transfers || 0),
    Number(job.stats?.totalTransfers || 0),
    job.createdAt,
    job.startedAt || null,
    job.finishedAt || null,
  )
}

function dbUpdateJob(job: Job) {
  db.run(
    `UPDATE jobs SET job_id = ?, status = ?, error = ?, output = ?, stats = ?,
       queue_pos = ?, bytes = ?, total_bytes = ?, transfers = ?, total_transfers = ?,
       started_at = ?, finished_at = ? WHERE id = ?`,
    job.jobId,
    job.status,
    job.error || null,
    job.output ? JSON.stringify(job.output) : null,
    job.stats ? JSON.stringify(job.stats) : null,
    job.queuePos,
    Number(job.stats?.bytes || 0),
    Number(job.stats?.totalBytes || 0),
    Number(job.stats?.transfers || 0),
    Number(job.stats?.totalTransfers || 0),
    job.startedAt || null,
    job.finishedAt || null,
    job.id,
  )
}

function dbGetJob(id: string): Job | null {
  const row = db.query("SELECT * FROM jobs WHERE id = ?").get(id) as JobRow | null
  return row ? decodeJob(row) : null
}

function dbListJobs(limit = 50, status?: JobStatus): Job[] {
  const rows = status
    ? (db.query("SELECT * FROM jobs WHERE status = ? ORDER BY created_at DESC LIMIT ?").all(status, limit) as JobRow[])
    : (db.query("SELECT * FROM jobs ORDER BY created_at DESC LIMIT ?").all(limit) as JobRow[])
  return rows.map(decodeJob)
}

function dbNextQueued(): Job | null {
  const row = db
    .query("SELECT * FROM jobs WHERE status = 'queued' ORDER BY queue_pos ASC, created_at ASC LIMIT 1")
    .get() as JobRow | null
  return row ? decodeJob(row) : null
}

function dbQueueJobs(): Job[] {
  const rows = db
    .query("SELECT * FROM jobs WHERE status = 'queued' ORDER BY queue_pos ASC, created_at ASC")
    .all() as JobRow[]
  return rows.map(decodeJob)
}

function dbNextQueuePos(): number {
  const row = db.query("SELECT COALESCE(MAX(queue_pos), 0) + 1 AS n FROM jobs").get() as { n: number }
  return Number(row?.n || 1)
}

function dbFailRunning(message: string) {
  db.run(
    "UPDATE jobs SET status = 'error', error = ?, finished_at = ? WHERE status = 'running'",
    message,
    nowIso(),
  )
}

function dbDeleteJob(id: string) {
  db.run("DELETE FROM jobs WHERE id = ? AND status NOT IN ('running', 'queued')", id)
}

function dbPruneJobs() {
  const keep = Math.max(50, settings.historyLimit)
  db.run(
    `DELETE FROM jobs WHERE id IN (
       SELECT id FROM jobs ORDER BY created_at DESC LIMIT -1 OFFSET ?
     ) AND status NOT IN ('running', 'queued')`,
    keep,
  )
}

function dbListSchedules(): Schedule[] {
  const rows = db.query("SELECT * FROM schedules ORDER BY created_at ASC").all() as ScheduleRow[]
  return rows.map(decodeSchedule)
}

function dbGetSchedule(id: string): Schedule | null {
  const row = db.query("SELECT * FROM schedules WHERE id = ?").get(id) as ScheduleRow | null
  return row ? decodeSchedule(row) : null
}

function dbPutSchedule(item: Schedule) {
  db.run(
    `INSERT INTO schedules (
       id, name, src_remote, src_path, dst_remote, dst_path, mode, dry_run,
       bwlimit, include, exclude, interval_minutes, enabled, last_run_at, next_run_at, created_at
     ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
     ON CONFLICT(id) DO UPDATE SET
       name = excluded.name, src_remote = excluded.src_remote, src_path = excluded.src_path,
       dst_remote = excluded.dst_remote, dst_path = excluded.dst_path, mode = excluded.mode,
       dry_run = excluded.dry_run, bwlimit = excluded.bwlimit, include = excluded.include,
       exclude = excluded.exclude, interval_minutes = excluded.interval_minutes,
       enabled = excluded.enabled, last_run_at = excluded.last_run_at,
       next_run_at = excluded.next_run_at`,
    item.id,
    item.name,
    item.srcRemote,
    item.srcPath,
    item.dstRemote,
    item.dstPath,
    item.mode,
    item.dryRun ? 1 : 0,
    item.bwlimit || null,
    item.include || null,
    item.exclude || null,
    item.intervalMinutes,
    item.enabled ? 1 : 0,
    item.lastRunAt || null,
    item.nextRunAt || null,
    item.createdAt,
  )
}

function dbDeleteSchedule(id: string) {
  db.run("DELETE FROM schedules WHERE id = ?", id)
}

function dbDueSchedules(at: string): Schedule[] {
  const rows = db
    .query(
      "SELECT * FROM schedules WHERE enabled = 1 AND (next_run_at IS NULL OR next_run_at <= ?) ORDER BY created_at ASC",
    )
    .all(at) as ScheduleRow[]
  return rows.map(decodeSchedule)
}

function dbDashboard() {
  const countRows = db.query("SELECT status, COUNT(*) AS n FROM jobs GROUP BY status").all() as {
    status: string
    n: number
  }[]
  const counts: Record<string, number> = {}
  for (const row of countRows) counts[row.status] = Number(row.n)
  const sums = db
    .query(
      `SELECT COALESCE(SUM(bytes), 0) AS bytes, COALESCE(SUM(total_bytes), 0) AS total_bytes,
              COALESCE(SUM(transfers), 0) AS transfers
       FROM jobs WHERE status IN ('success', 'dry-run', 'error', 'stopped')`,
    )
    .get() as { bytes: number; total_bytes: number; transfers: number }
  const finished = (counts.success || 0) + (counts["dry-run"] || 0) + (counts.error || 0) + (counts.stopped || 0)
  const succeeded = (counts.success || 0) + (counts["dry-run"] || 0)
  const cutoff = new Date(Date.now() - 6 * 86400000)
  const dayRows = db
    .query(
      `SELECT substr(started_at, 1, 10) AS day, COUNT(*) AS n, COALESCE(SUM(bytes), 0) AS bytes
       FROM jobs WHERE started_at >= ? GROUP BY day`,
    )
    .all(cutoff.toISOString()) as { day: string; n: number; bytes: number }[]
  const dayMap = new Map(dayRows.map((row) => [row.day, row]))
  const days: { date: string; jobs: number; bytes: number }[] = []
  for (let i = 6; i >= 0; i--) {
    const date = new Date(Date.now() - i * 86400000).toISOString().slice(0, 10)
    const row = dayMap.get(date)
    days.push({ date, jobs: Number(row?.n || 0), bytes: Number(row?.bytes || 0) })
  }
  return {
    totals: {
      jobs: Object.values(counts).reduce((sum, n) => sum + n, 0),
      success: counts.success || 0,
      failed: counts.error || 0,
      stopped: counts.stopped || 0,
      dryRun: counts["dry-run"] || 0,
      queued: counts.queued || 0,
      running: counts.running || 0,
      bytes: Number(sums?.bytes || 0),
      totalBytes: Number(sums?.total_bytes || 0),
      files: Number(sums?.transfers || 0),
      successRate: finished ? Math.round((succeeded / finished) * 1000) / 10 : 0,
    },
    days,
    recent: dbListJobs(8),
    remotes: dbListRemotes().length,
    schedules: dbListSchedules().length,
  }
}

// ---------- 旧 JSON 数据迁移 ----------

function readJson<T>(path: string, fallback: T): T {
  try {
    return JSON.parse(readFileSync(path, "utf8")) as T
  } catch {
    return fallback
  }
}

function migrateLegacyData() {
  const flag = db.query("SELECT value FROM settings WHERE key = 'legacy_migrated'").get() as
    | { value: string }
    | null
  if (flag?.value) return
  let importedRemotes = 0
  let importedJobs = 0
  const legacyRemotes = readJson<Record<string, { basePath?: string; createdAt?: string }>>(LEGACY_REMOTES, {})
  for (const [name, meta] of Object.entries(legacyRemotes)) {
    if (!name || !meta?.basePath || dbGetRemote(name)) continue
    dbPutRemote({
      name,
      basePath: String(meta.basePath),
      createdAt: meta.createdAt || nowIso(),
      updatedAt: nowIso(),
    })
    importedRemotes++
  }
  const legacyJobs = readJson<any[]>(LEGACY_HISTORY, [])
  for (const legacy of Array.isArray(legacyJobs) ? legacyJobs : []) {
    const id = String(legacy?.id || "")
    if (!id || dbGetJob(id)) continue
    const srcFs = String(legacy.srcFs || "")
    const dstFs = String(legacy.dstFs || "")
    const parts = (label: string) => {
      const text = String(label || "")
      const index = text.indexOf(":")
      return index >= 0 ? { remote: text.slice(0, index), path: text.slice(index + 1).replace(/^\/+/, "") } : { remote: "", path: "" }
    }
    const src = parts(legacy.srcLabel)
    const dst = parts(legacy.dstLabel)
    let status = String(legacy.status || "success")
    if (status === "running") status = "error"
    const stats = legacy.stats && typeof legacy.stats === "object" ? (legacy.stats as JobStats) : undefined
    dbInsertJob({
      id,
      jobId: null,
      srcRemote: src.remote,
      srcPath: src.path,
      dstRemote: dst.remote,
      dstPath: dst.path,
      srcFs,
      dstFs,
      srcLabel: String(legacy.srcLabel || srcFs),
      dstLabel: String(legacy.dstLabel || dstFs),
      mode: "sync",
      dryRun: Boolean(legacy.dryRun),
      bwlimit: legacy.bwlimit ? String(legacy.bwlimit) : undefined,
      status: status as JobStatus,
      queuePos: 0,
      createdAt: String(legacy.startedAt || nowIso()),
      startedAt: legacy.startedAt ? String(legacy.startedAt) : undefined,
      finishedAt: legacy.finishedAt ? String(legacy.finishedAt) : undefined,
      error: status === "error" ? String(legacy.error || "应用重启，旧任务已中断") : undefined,
      output: Array.isArray(legacy.output) ? legacy.output.map(String) : undefined,
      stats,
    })
    importedJobs++
  }
  db.run(
    "INSERT INTO settings (key, value) VALUES ('legacy_migrated', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
    JSON.stringify({ at: nowIso(), importedRemotes, importedJobs }),
  )
  if (importedRemotes || importedJobs) {
    log(`已迁移旧数据：${importedRemotes} 个远端，${importedJobs} 条历史`)
  }
}

settings = dbGetSettings()
migrateLegacyData()
dbFailRunning("应用重启，任务中断")

// ---------- rclone RC 客户端与进程守护 ----------

async function rc(method: string, params: Record<string, unknown> = {}, timeoutMs = 20000): Promise<any> {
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

async function probe(port: number): Promise<{ version: string; configPath: string } | null> {
  try {
    const response = await fetch(`http://127.0.0.1:${port}/core/version`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: "{}",
      signal: AbortSignal.timeout(1500),
    })
    if (!response.ok) return null
    const data: any = await response.json()
    if (typeof data?.version !== "string") return null
    let configPath = ""
    try {
      const paths = await fetch(`http://127.0.0.1:${port}/config/paths`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: "{}",
        signal: AbortSignal.timeout(1500),
      })
      if (paths.ok) {
        const info: any = await paths.json()
        configPath = String(info?.config || "")
      }
    } catch {
      // older rclone may not expose config/paths; treat as compatible
    }
    return { version: data.version, configPath }
  } catch {
    return null
  }
}

async function probePid(port: number): Promise<number | null> {
  try {
    const response = await fetch(`http://127.0.0.1:${port}/core/pid`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: "{}",
      signal: AbortSignal.timeout(1500),
    })
    if (!response.ok) return null
    const data: any = await response.json()
    const pid = Number(data?.pid)
    return Number.isFinite(pid) && pid > 0 ? pid : null
  } catch {
    return null
  }
}

async function waitReady(port: number, timeoutMs: number): Promise<string | null> {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    const info = await probe(port)
    if (info) return info.version
    await Bun.sleep(250)
  }
  return null
}

let startLock: Promise<void> | null = null
let restarting = false
let lastRestartAt = 0

async function ensureStarted(): Promise<void> {
  if (startLock) return startLock
  startLock = doStart().finally(() => {
    startLock = null
  })
  return startLock
}

async function doStart(): Promise<void> {
  state.phase = "starting"
  state.message = "正在启动 rclone…"
  state.error = ""
  state.failures = 0
  ensureDirs()
  const binary = findRclone()
  if (!binary) {
    state.phase = "error"
    state.message = "缺少随包的 rclone"
    state.error = "缺少随包的 rclone，请先运行 python3 scripts/fetch-runtime.py"
    throw new Error(state.error)
  }
  // 复用上次会话留下、配置相同的 rclone rcd
  for (let port = RC_BASE_PORT; port < RC_BASE_PORT + 12; port++) {
    const info = await probe(port)
    if (info && (!info.configPath || resolve(info.configPath) === resolve(CONFIG))) {
      state.rcPort = port
      state.version = info.version.replace(/^v/, "")
      state.phase = "ready"
      state.message = "rclone 已就绪（复用现有进程）"
      state.startedAt = Date.now()
      state.pid = await probePid(port)
      log(`复用 rclone rcd :${port} ${info.version}`)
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
    state.pid = child.pid ?? null
    state.stderr = []
    child.stderr?.on("data", (chunk: Buffer) => {
      const text = chunk.toString().trim()
      if (!text) return
      state.stderr.push(text)
      if (state.stderr.length > 20) state.stderr.shift()
      log(`stderr: ${text.slice(0, 300)}`)
    })
    child.on("exit", (code) => {
      if (state.child !== child) return
      state.child = null
      state.pid = null
      if (state.shuttingDown) return
      if (state.phase === "ready") {
        state.phase = "error"
        state.error = `rclone 进程退出（code ${code ?? "?"}）：${state.stderr.slice(-2).join(" ")}`
        state.message = "rclone 已停止，正在尝试恢复"
        log(state.error)
      }
    })
    const version = await waitReady(port, 12000)
    if (version) {
      state.rcPort = port
      state.version = version.replace(/^v/, "")
      state.phase = "ready"
      state.message = "rclone 已就绪"
      state.startedAt = Date.now()
      log(`rclone rcd 已启动 :${port} ${version}`)
      return
    }
    try {
      child.kill("SIGTERM")
    } catch {
      // ignore
    }
    if (state.child === child) state.child = null
    state.pid = null
  }
  state.phase = "error"
  state.message = "rclone 启动失败"
  state.error = `rclone rcd 启动失败：${state.stderr.slice(-2).join(" ") || "端口被占用"}`
  throw new Error(state.error)
}

function stopRcChild() {
  const child = state.child
  const pid = state.pid
  if (child) {
    try {
      child.kill("SIGTERM")
    } catch {
      // ignore
    }
  } else if (pid) {
    try {
      process.kill(pid, "SIGTERM")
    } catch {
      // ignore
    }
  }
  state.child = null
  state.pid = null
  state.rcPort = 0
}

async function restartRc(reason: string): Promise<void> {
  if (restarting || state.shuttingDown) return
  const cooldown = Math.min(30000, 2000 * Math.max(1, state.restarts))
  if (Date.now() - lastRestartAt < cooldown) return
  restarting = true
  lastRestartAt = Date.now()
  state.restarts++
  state.failures = 0
  log(`重启 rclone（${reason}，第 ${state.restarts} 次）`)
  stopRcChild()
  state.phase = "starting"
  state.message = `正在恢复 rclone（${reason}）…`
  state.error = ""
  try {
    await ensureStarted()
  } catch (error) {
    state.phase = "error"
    state.message = "rclone 恢复失败"
    state.error = error instanceof Error ? error.message : String(error)
  } finally {
    restarting = false
  }
}

async function supervise() {
  if (state.shuttingDown || !settings.autoRestart || restarting) return
  if (state.phase === "ready") {
    if (!state.rcPort) return
    const info = await probe(state.rcPort)
    if (info) {
      state.failures = 0
      return
    }
    state.failures++
    if (state.failures >= 3) {
      void restartRc("健康检查连续失败")
    }
    return
  }
  if (state.phase === "error") {
    void restartRc("rclone 未运行")
  }
}

function logTail(limit = 200): string[] {
  try {
    if (!existsSync(LOG)) return []
    const size = statSync(LOG).size
    const length = Math.min(size, 256 * 1024)
    const buffer = Buffer.alloc(length)
    const fd = openSync(LOG, "r")
    readSync(fd, buffer, 0, length, size - length)
    closeSync(fd)
    return buffer
      .toString("utf8")
      .split("\n")
      .filter((line) => line.trim())
      .slice(-limit)
  } catch {
    return []
  }
}

// ---------- 远端、目录与文件操作 ----------

async function listRcloneRemotes(): Promise<string[]> {
  const data = await rc("config/listremotes")
  return Array.isArray(data?.remotes) ? data.remotes : []
}

async function createRemote(input: { name?: string; path?: string }): Promise<RemoteMeta> {
  if (state.phase !== "ready") throw new Error("rclone 尚未就绪")
  const name = String(input.name || "").trim()
  if (!/^[A-Za-z0-9_-]{1,40}$/.test(name)) {
    throw new Error("远端名称只能包含字母、数字、下划线和短横线（1–40 位）")
  }
  if (dbGetRemote(name)) throw new Error(`远端 ${name} 已存在`)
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
  const meta: RemoteMeta = { name, basePath, createdAt: nowIso() }
  dbPutRemote(meta)
  log(`新建本地远端 ${name} -> ${basePath}`)
  return meta
}

async function updateRemote(name: string, path: string): Promise<RemoteMeta> {
  const meta = remoteMeta(name)
  const basePath = expandPath(path)
  mkdirSync(basePath, { recursive: true })
  if (!statSync(basePath).isDirectory()) throw new Error("目标不是目录")
  const updated: RemoteMeta = { ...meta, basePath, updatedAt: nowIso() }
  dbPutRemote(updated)
  log(`更新远端 ${name} -> ${basePath}`)
  return updated
}

async function deleteRemote(name: string): Promise<void> {
  if (!dbGetRemote(name)) throw new Error(`未知远端 ${name}`)
  if (activeId && activeJob()?.srcRemote === name) throw new Error("该远端正在执行任务，请先取消")
  if (activeId && activeJob()?.dstRemote === name) throw new Error("该远端正在执行任务，请先取消")
  if (dbQueueJobs().some((job) => job.srcRemote === name || job.dstRemote === name)) {
    throw new Error("队列中还有使用该远端的任务，请先取消")
  }
  await rc("config/delete", { name }).catch(() => undefined)
  dbDeleteRemote(name)
  db.run("DELETE FROM schedules WHERE src_remote = ? OR dst_remote = ?", name, name)
  log(`删除远端 ${name}`)
}

function remoteMeta(name: string): RemoteMeta {
  const meta = dbGetRemote(name)
  if (!meta) throw new Error(`未知远端 ${name}`)
  return meta
}

async function browse(remoteName: string, subPath: string) {
  const meta = remoteMeta(remoteName)
  const { abs, rel } = resolveInside(meta.basePath, subPath)
  if (!existsSync(abs)) throw new Error(`目录不存在：${abs}`)
  if (!statSync(abs).isDirectory()) throw new Error("目标不是目录")
  const fsPath = `${remoteName}:${abs}`
  const data = await rc("operations/list", { fs: fsPath, remote: "", opt: {} })
  const list: any[] = Array.isArray(data?.list) ? data.list : []
  const entries = list
    .map((item) => {
      const name = String(item.Name || "")
      return {
        name,
        path: rel ? `${rel}/${name}` : name,
        isDir: Boolean(item.IsDir),
        size: Number(item.Size || 0),
        modTime: item.ModTime || "",
        mimeType: item.MimeType || "",
        encrypted: Boolean(item.Encrypted),
      }
    })
    .filter((item) => item.name)
    .sort((a, b) => (a.isDir === b.isDir ? a.name.localeCompare(b.name) : a.isDir ? -1 : 1))
  const totalSize = entries.filter((item) => !item.isDir).reduce((sum, item) => sum + item.size, 0)
  return {
    remote: remoteName,
    path: rel,
    absPath: abs,
    entries,
    summary: {
      dirs: entries.filter((item) => item.isDir).length,
      files: entries.filter((item) => !item.isDir).length,
      bytes: totalSize,
    },
  }
}

async function mkdirEntry(remoteName: string, parentPath: string, name: string) {
  const meta = remoteMeta(remoteName)
  const folder = safeName(name, "文件夹名称")
  const target = resolveInside(meta.basePath, join(parentPath || ".", folder))
  if (existsSync(target.abs)) throw new Error(`已存在同名文件或目录：${target.rel}`)
  await rc("operations/mkdir", { fs: `${remoteName}:${target.abs}`, remote: "" })
  log(`新建目录 ${remoteName}:${target.rel}`)
  return { remote: remoteName, path: target.rel }
}

async function deleteEntry(remoteName: string, subPath: string) {
  const meta = remoteMeta(remoteName)
  const target = resolveInside(meta.basePath, subPath)
  if (!target.rel) throw new Error("不能删除远端根目录")
  if (!existsSync(target.abs)) throw new Error("文件或目录不存在")
  const running = activeId ? activeJob() : null
  if (running && (running.srcRemote === remoteName || running.dstRemote === remoteName)) {
    const srcPath = running.srcRemote === remoteName ? running.srcPath : running.dstPath
    if (target.rel === srcPath || target.rel.startsWith(srcPath + "/") || srcPath.startsWith(target.rel + "/")) {
      throw new Error("该路径正在被运行中的任务使用")
    }
  }
  const isDir = statSync(target.abs).isDirectory()
  if (isDir) await rc("operations/purge", { fs: `${remoteName}:${target.abs}`, remote: "" })
  else await rc("operations/deletefile", { fs: `${remoteName}:${target.abs}`, remote: "" })
  log(`删除 ${remoteName}:${target.rel}${isDir ? "（目录）" : ""}`)
  return { remote: remoteName, path: target.rel, isDir }
}

function readTextFile(remoteName: string, subPath: string, maxBytes = 256 * 1024) {
  const meta = remoteMeta(remoteName)
  const target = resolveInside(meta.basePath, subPath)
  if (!existsSync(target.abs)) throw new Error("文件不存在")
  const info = statSync(target.abs)
  if (!info.isFile()) throw new Error("不是文件")
  const length = Math.min(info.size, Math.max(1024, Math.min(maxBytes, 1024 * 1024)))
  const buffer = Buffer.alloc(length)
  const fd = openSync(target.abs, "r")
  try {
    readSync(fd, buffer, 0, length, 0)
  } finally {
    closeSync(fd)
  }
  const binary = buffer.includes(0)
  return {
    remote: remoteName,
    path: target.rel,
    size: info.size,
    truncated: info.size > length,
    binary,
    content: binary ? "" : buffer.toString("utf8"),
    mimeType: guessMime(target.abs),
  }
}

function fileTarget(remoteName: string, subPath: string) {
  const meta = remoteMeta(remoteName)
  const target = resolveInside(meta.basePath, subPath)
  if (!existsSync(target.abs)) throw new Error("文件不存在")
  const info = statSync(target.abs)
  if (!info.isFile()) throw new Error("不是文件")
  return { ...target, size: info.size, mimeType: guessMime(target.abs) }
}

async function aboutRemote(remoteName: string) {
  const meta = remoteMeta(remoteName)
  const data = await rc("operations/about", { fs: `${remoteName}:${meta.basePath}` }, 8000)
  return {
    remote: remoteName,
    total: Number(data?.total || 0),
    used: Number(data?.used || 0),
    free: Number(data?.free || 0),
    trashed: Number(data?.trashed || 0),
  }
}

async function usageAll() {
  const remotes = dbListRemotes()
  return Promise.all(
    remotes.map(async (remote) => {
      try {
        return await aboutRemote(remote.name)
      } catch (error) {
        return {
          remote: remote.name,
          total: 0,
          used: 0,
          free: 0,
          trashed: 0,
          error: error instanceof Error ? error.message : String(error),
        }
      }
    }),
  )
}

type SyncInput = {
  srcRemote: string
  srcPath: string
  dstRemote: string
  dstPath: string
  mode: "sync" | "copy"
  dryRun: boolean
  bwlimit: string
  include: string
  exclude: string
}

function normalizeSyncInput(input: Partial<SyncInput>): SyncInput {
  const srcName = String(input.srcRemote || "").trim()
  const dstName = String(input.dstRemote || "").trim()
  const srcMeta = remoteMeta(srcName)
  const dstMeta = remoteMeta(dstName)
  const mode = input.mode === "copy" ? "copy" : "sync"
  const src = resolveInside(srcMeta.basePath, String(input.srcPath || ""))
  const dst = resolveInside(dstMeta.basePath, String(input.dstPath || ""))
  if (src.abs === dst.abs) throw new Error("源目录和目标目录不能相同")
  if (dst.abs.startsWith(src.abs + sep) || src.abs.startsWith(dst.abs + sep)) {
    throw new Error("源目录和目标目录不能互相包含")
  }
  if (!existsSync(src.abs) || !statSync(src.abs).isDirectory()) throw new Error("源目录不存在")
  const bwlimit = String(input.bwlimit || "").trim()
  if (bwlimit && !/^(\d+(\.\d+)?[kKmMgG]?|off|0)$/.test(bwlimit)) {
    throw new Error("限速格式不正确，例如 5M、500K")
  }
  const include = String(input.include || "").trim()
  const exclude = String(input.exclude || "").trim()
  if (include.length > 400 || exclude.length > 400) throw new Error("过滤规则过长")
  return {
    srcRemote: srcName,
    srcPath: src.rel,
    dstRemote: dstName,
    dstPath: dst.rel,
    mode,
    dryRun: Boolean(input.dryRun),
    bwlimit,
    include,
    exclude,
  }
}

function buildFilters(include: string, exclude: string): string[] {
  const rules: string[] = []
  const split = (value: string) =>
    value
      .split(",")
      .map((item) => item.trim())
      .filter(Boolean)
  for (const pattern of split(exclude)) rules.push(`- ${pattern}`)
  const includes = split(include)
  for (const pattern of includes) rules.push(`+ ${pattern}`)
  if (includes.length) rules.push("- **")
  return rules
}

// ---------- 任务队列与进度 ----------

let activeId: string | null = null
let jobSeq = 0
let pumping = false
let watchTimer: ReturnType<typeof setTimeout> | null = null
let ticking = false
let tickCount = 0
const watchFailures = new Map<string, number>()
const cancelledJobs = new Set<string>()

function activeJob(): Job | null {
  return activeId ? dbGetJob(activeId) : null
}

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
  if (!stats) {
    return {
      percent: job.status === "running" ? 0 : job.status === "queued" ? 0 : 100,
      bytes: 0,
      totalBytes: 0,
      speed: 0,
      eta: null,
      errors: 0,
      current: "",
      elapsedTime: 0,
      lastError: "",
    }
  }
  let percent = 0
  if (stats.totalBytes > 0) percent = Math.min(100, (stats.bytes / stats.totalBytes) * 100)
  else if (job.status !== "running" && job.status !== "queued") percent = 100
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

async function enqueueSync(input: Partial<SyncInput>): Promise<Job> {
  const normalized = normalizeSyncInput(input)
  const srcMeta = remoteMeta(normalized.srcRemote)
  const dstMeta = remoteMeta(normalized.dstRemote)
  const src = resolveInside(srcMeta.basePath, normalized.srcPath)
  const dst = resolveInside(dstMeta.basePath, normalized.dstPath)
  mkdirSync(dst.abs, { recursive: true })
  const job: Job = {
    id: `job-${Date.now().toString(36)}-${++jobSeq}`,
    jobId: null,
    srcRemote: normalized.srcRemote,
    srcPath: normalized.srcPath,
    dstRemote: normalized.dstRemote,
    dstPath: normalized.dstPath,
    srcFs: `${normalized.srcRemote}:${src.abs}`,
    dstFs: `${normalized.dstRemote}:${dst.abs}`,
    srcLabel: `${normalized.srcRemote}:${normalized.srcPath || "/"}`,
    dstLabel: `${normalized.dstRemote}:${normalized.dstPath || "/"}`,
    mode: normalized.mode,
    dryRun: normalized.dryRun,
    bwlimit: normalized.bwlimit || undefined,
    include: normalized.include || undefined,
    exclude: normalized.exclude || undefined,
    status: "queued",
    queuePos: dbNextQueuePos(),
    createdAt: nowIso(),
  }
  dbInsertJob(job)
  dbPruneJobs()
  log(`任务入队 ${job.srcLabel} -> ${job.dstLabel} (${job.mode}${job.dryRun ? ", dry-run" : ""})`)
  void pumpQueue()
  return job
}

async function startQueuedJob(job: Job): Promise<void> {
  if (state.phase !== "ready") throw new Error("rclone 尚未就绪")
  const srcMeta = remoteMeta(job.srcRemote)
  const dstMeta = remoteMeta(job.dstRemote)
  const src = resolveInside(srcMeta.basePath, job.srcPath)
  const dst = resolveInside(dstMeta.basePath, job.dstPath)
  if (!existsSync(src.abs) || !statSync(src.abs).isDirectory()) throw new Error("源目录不存在")
  mkdirSync(dst.abs, { recursive: true })
  if (job.bwlimit) await rc("core/bwlimit", { rate: job.bwlimit })
  const method = job.mode === "copy" ? "sync/copy" : "sync/sync"
  const params: Record<string, unknown> = {
    srcFs: `${job.srcRemote}:${src.abs}`,
    dstFs: `${job.dstRemote}:${dst.abs}`,
    _async: true,
    _group: job.id,
  }
  if (job.dryRun) params.dryRun = true
  const filters = buildFilters(job.include || "", job.exclude || "")
  if (filters.length) params._filter = { FilterRule: filters }
  const started = await rc(method, params)
  const jobId = Number(started?.jobid)
  if (!Number.isFinite(jobId)) throw new Error("rclone 未返回 jobid")
  job.jobId = jobId
  job.status = "running"
  job.startedAt = nowIso()
  job.queuePos = 0
  activeId = job.id
  watchFailures.delete(job.id)
  dbUpdateJob(job)
  log(`开始${job.mode === "copy" ? "复制" : "同步"} ${job.srcLabel} -> ${job.dstLabel} (job ${jobId})`)
}

async function pumpQueue(): Promise<void> {
  if (pumping || activeId || state.phase !== "ready" || state.shuttingDown) return
  pumping = true
  let started = false
  try {
    const job = dbNextQueued()
    if (!job) return
    try {
      await startQueuedJob(job)
      started = true
    } catch (error) {
      job.status = "error"
      job.finishedAt = nowIso()
      job.error = error instanceof Error ? error.message : String(error)
      job.queuePos = 0
      dbUpdateJob(job)
      log(`任务启动失败 ${job.id}: ${job.error}`)
      if (job.bwlimit) await rc("core/bwlimit", { rate: "off" }).catch(() => undefined)
    }
  } finally {
    pumping = false
  }
  if (!started && !activeId) {
    setTimeout(() => void pumpQueue(), 200)
  }
}

function finalizeJob(job: Job, status: any, stats: JobStats | null) {
  if (cancelledJobs.has(job.id)) {
    cancelledJobs.delete(job.id)
    if (activeId === job.id) activeId = null
    watchFailures.delete(job.id)
    return
  }
  job.finishedAt = nowIso()
  job.output = Array.isArray(status?.output) ? status.output.slice(-30) : []
  if (status?.success) {
    job.status = job.dryRun ? "dry-run" : "success"
    job.error = ""
  } else {
    job.status = "error"
    job.error = String(status?.error || stats?.lastError || "同步失败")
  }
  if (stats) job.stats = stats
  job.queuePos = 0
  activeId = null
  watchFailures.delete(job.id)
  dbUpdateJob(job)
  dbPruneJobs()
  log(`任务结束 ${job.id} ${job.status}${job.error ? ` ${job.error}` : ""}`)
}

async function watchActive(): Promise<void> {
  if (!activeId) return
  const job = dbGetJob(activeId)
  if (!job) {
    activeId = null
    return
  }
  try {
    const [status, rawStats] = await Promise.all([
      rc("job/status", { jobid: job.jobId }),
      rc("core/stats", { group: job.id }).catch(() => null),
    ])
    if (cancelledJobs.has(job.id)) {
      if (activeId === job.id) activeId = null
      cancelledJobs.delete(job.id)
      watchFailures.delete(job.id)
      return
    }
    const stats = rawStats ? pickStats(rawStats) : null
    if (stats) job.stats = stats
    watchFailures.delete(job.id)
    if (status?.finished) {
      finalizeJob(job, status, stats)
      if (job.bwlimit) {
        await rc("core/bwlimit", { rate: "off" }).catch(() => undefined)
      }
    } else {
      dbUpdateJob(job)
    }
  } catch (error) {
    const failures = (watchFailures.get(job.id) || 0) + 1
    watchFailures.set(job.id, failures)
    log(`轮询任务失败 ${job.id} (${failures}): ${error instanceof Error ? error.message : String(error)}`)
    if (failures >= 8) {
      job.status = "error"
      job.finishedAt = nowIso()
      job.error = "无法读取 rclone 任务状态，可能进程已重启"
      job.queuePos = 0
      activeId = null
      watchFailures.delete(job.id)
      dbUpdateJob(job)
      if (job.bwlimit) await rc("core/bwlimit", { rate: "off" }).catch(() => undefined)
    }
  }
}

async function stopJob(id: string): Promise<Job> {
  const job = dbGetJob(id)
  if (!job) throw new Error("任务不存在")
  if (job.status === "queued") {
    job.status = "stopped"
    job.finishedAt = nowIso()
    job.error = "已从队列取消"
    job.queuePos = 0
    dbUpdateJob(job)
    log(`取消排队任务 ${job.id}`)
    return job
  }
  if (job.status !== "running") return job
  cancelledJobs.add(id)
  if (job.jobId !== null) {
    await rc("job/stop", { jobid: job.jobId }).catch(() => undefined)
  }
  job.status = "stopped"
  job.finishedAt = nowIso()
  job.error = job.error || "已手动取消"
  job.queuePos = 0
  if (activeId === id) activeId = null
  watchFailures.delete(id)
  dbUpdateJob(job)
  if (job.bwlimit) await rc("core/bwlimit", { rate: "off" }).catch(() => undefined)
  log(`取消任务 ${job.id}`)
  void pumpQueue()
  return job
}

async function retryJob(id: string): Promise<Job> {
  const job = dbGetJob(id)
  if (!job) throw new Error("任务不存在")
  if (job.status === "running" || job.status === "queued") throw new Error("任务仍在运行")
  return enqueueSync({
    srcRemote: job.srcRemote,
    srcPath: job.srcPath,
    dstRemote: job.dstRemote,
    dstPath: job.dstPath,
    mode: job.mode,
    dryRun: job.dryRun,
    bwlimit: job.bwlimit || "",
    include: job.include || "",
    exclude: job.exclude || "",
  })
}

// ---------- 计划任务、快照与 SSE ----------

function createSchedule(input: Partial<Schedule> & { intervalMinutes?: number }): Schedule {
  const normalized = normalizeSyncInput(input)
  const intervalMinutes = Math.min(10080, Math.max(1, Math.round(Number(input.intervalMinutes) || 60)))
  const item: Schedule = {
    id: `sch-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 6)}`,
    name: String(input.name || "").trim() || `${normalized.srcRemote} → ${normalized.dstRemote}`,
    srcRemote: normalized.srcRemote,
    srcPath: normalized.srcPath,
    dstRemote: normalized.dstRemote,
    dstPath: normalized.dstPath,
    mode: normalized.mode,
    dryRun: normalized.dryRun,
    bwlimit: normalized.bwlimit || undefined,
    include: normalized.include || undefined,
    exclude: normalized.exclude || undefined,
    intervalMinutes,
    enabled: input.enabled !== false,
    nextRunAt: new Date(Date.now() + intervalMinutes * 60000).toISOString(),
    createdAt: nowIso(),
  }
  dbPutSchedule(item)
  log(`新建计划 ${item.name}，每 ${intervalMinutes} 分钟`)
  return item
}

function updateSchedule(id: string, patch: Partial<Schedule>): Schedule {
  const item = dbGetSchedule(id)
  if (!item) throw new Error("计划不存在")
  if (patch.name !== undefined) item.name = String(patch.name).trim() || item.name
  if (patch.intervalMinutes !== undefined) {
    item.intervalMinutes = Math.min(10080, Math.max(1, Math.round(Number(patch.intervalMinutes) || 60)))
  }
  if (patch.enabled !== undefined) {
    item.enabled = Boolean(patch.enabled)
    item.nextRunAt = item.enabled
      ? new Date(Date.now() + item.intervalMinutes * 60000).toISOString()
      : undefined
  }
  dbPutSchedule(item)
  return item
}

async function enqueueSchedule(item: Schedule, manual = false): Promise<Job> {
  const job = await enqueueSync({
    srcRemote: item.srcRemote,
    srcPath: item.srcPath,
    dstRemote: item.dstRemote,
    dstPath: item.dstPath,
    mode: item.mode,
    dryRun: item.dryRun,
    bwlimit: item.bwlimit || "",
    include: item.include || "",
    exclude: item.exclude || "",
  })
  item.lastRunAt = nowIso()
  if (!manual) {
    item.nextRunAt = new Date(Date.now() + item.intervalMinutes * 60000).toISOString()
  }
  dbPutSchedule(item)
  return job
}

async function runDueSchedules() {
  const due = dbDueSchedules(nowIso())
  for (const item of due) {
    try {
      await enqueueSchedule(item)
      log(`计划触发 ${item.name}`)
    } catch (error) {
      item.nextRunAt = new Date(Date.now() + item.intervalMinutes * 60000).toISOString()
      dbPutSchedule(item)
      log(`计划触发失败 ${item.name}: ${error instanceof Error ? error.message : String(error)}`)
    }
  }
}

function buildSnapshot() {
  const active = activeId ? dbGetJob(activeId) : null
  const queue = dbQueueJobs()
  return {
    ok: true,
    phase: state.phase,
    ready: state.phase === "ready",
    message: state.message,
    error: state.error,
    version: state.version,
    rcPort: state.rcPort,
    pid: state.pid,
    restarts: state.restarts,
    uptimeMs: Date.now() - STARTED_AT,
    serverTime: nowIso(),
    dataDir: DATA,
    dbFile: DB_FILE,
    rcloneBinary: findRclone() || "",
    remotes: dbListRemotes(),
    active: active ? jobView(active) : null,
    queue: queue.map(jobView),
    counts: {
      queued: queue.length,
      running: active ? 1 : 0,
      remotes: dbListRemotes().length,
      schedules: dbListSchedules().length,
    },
    settings,
    schedules: dbListSchedules(),
  }
}

let snapshotCache: ReturnType<typeof buildSnapshot> = buildSnapshot()

function refreshSnapshot() {
  snapshotCache = buildSnapshot()
  return snapshotCache
}

type SseClient = {
  send: (event: string, data: unknown) => void
}

const sseClients = new Set<SseClient>()

function broadcastSnapshot() {
  if (!sseClients.size) return
  const data = refreshSnapshot()
  for (const client of [...sseClients]) {
    try {
      client.send("snapshot", data)
    } catch {
      sseClients.delete(client)
    }
  }
}

function sseResponse(request: Request): Response {
  const encoder = new TextEncoder()
  let heartbeat: ReturnType<typeof setInterval> | null = null
  let client: SseClient | null = null
  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      const write = (chunk: string) => {
        try {
          controller.enqueue(encoder.encode(chunk))
        } catch {
          // client went away
        }
      }
      client = {
        send: (event, data) => write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`),
      }
      sseClients.add(client)
      client.send("snapshot", refreshSnapshot())
      heartbeat = setInterval(() => write(": ping\n\n"), 15000)
      request.signal.addEventListener("abort", () => {
        if (heartbeat) clearInterval(heartbeat)
        if (client) sseClients.delete(client)
        try {
          controller.close()
        } catch {
          // ignore
        }
      })
    },
    cancel() {
      if (heartbeat) clearInterval(heartbeat)
      if (client) sseClients.delete(client)
    },
  })
  return new Response(stream, {
    headers: {
      "content-type": "text/event-stream; charset=utf-8",
      "cache-control": "no-cache, no-transform",
      connection: "keep-alive",
      "x-accel-buffering": "no",
    },
  })
}

async function tick() {
  if (ticking) return
  ticking = true
  try {
    if (state.phase === "ready") {
      await watchActive()
      await runDueSchedules()
    }
    broadcastSnapshot()
    if (++tickCount % 5 === 0) void supervise()
  } finally {
    ticking = false
    scheduleTick()
  }
}

function scheduleTick() {
  if (watchTimer) clearTimeout(watchTimer)
  watchTimer = setTimeout(() => void tick(), settings.statsIntervalMs)
}

// ---------- 历史与错误 ----------

function listHistory(limit = 50, status?: JobStatus) {
  return dbListJobs(limit, status).map(jobView)
}

function tailErrors(limit = 40) {
  const fromHistory = dbListJobs(200)
    .filter((job) => job.status === "error" && job.error)
    .slice(0, 15)
    .map((job) => ({
      time: job.finishedAt || job.startedAt || job.createdAt,
      source: "task",
      message: `${job.srcLabel} → ${job.dstLabel}: ${job.error}`,
    }))
  const fromLog = logTail(800)
    .filter((line) => /ERROR|Failed|failed|error/i.test(line))
    .map((line) => ({ time: "", source: "log", message: line.trim().slice(0, 500) }))
  return [...fromHistory, ...fromLog].slice(0, limit)
}

// ---------- 诊断 ----------

async function diagnosticsPayload() {
  let configDump: any = null
  try {
    configDump = await rc("config/dump")
  } catch {
    configDump = null
  }
  let dbSize = 0
  try {
    dbSize = statSync(DB_FILE).size
  } catch {
    dbSize = 0
  }
  return {
    app: APP_ID,
    version: state.version,
    phase: state.phase,
    message: state.message,
    rcPort: state.rcPort,
    pid: state.pid,
    restarts: state.restarts,
    uptimeMs: Date.now() - STARTED_AT,
    dataDir: DATA,
    dbFile: DB_FILE,
    dbSize,
    rcloneBinary: findRclone() || "",
    settings,
    totals: dbDashboard().totals,
    remotes: dbListRemotes(),
    schedules: dbListSchedules(),
    config: configDump,
    log: logTail(120),
  }
}

async function readBody(request: Request): Promise<Record<string, any>> {
  const text = await request.text()
  if (!text.trim()) return {}
  try {
    const data = JSON.parse(text)
    if (!data || typeof data !== "object") throw new Error("not object")
    return data as Record<string, any>
  } catch {
    throw new Error("请求体不是合法 JSON")
  }
}

async function manualRestart() {
  if (restarting) throw new Error("正在重启，请稍候")
  restarting = true
  state.shuttingDown = false
  stopRcChild()
  state.phase = "starting"
  state.message = "正在重启 rclone…"
  state.error = ""
  state.failures = 0
  try {
    await ensureStarted()
    state.restarts++
    log("已手动重启 rclone")
    return refreshSnapshot()
  } finally {
    restarting = false
  }
}

// ---------- actions ----------

async function runAction(name: string, args: Record<string, unknown>): Promise<unknown> {
  switch (name) {
    case "get_status":
      return refreshSnapshot()
    case "list_remotes":
      return { remotes: dbListRemotes() }
    case "create_remote":
      return await createRemote({ name: String(args.name || ""), path: String(args.path || "") })
    case "update_remote":
      return await updateRemote(String(args.name || ""), String(args.path || ""))
    case "delete_remote":
      await deleteRemote(String(args.name || ""))
      return { ok: true }
    case "browse":
      return await browse(String(args.remote || ""), String(args.path || ""))
    case "start_sync":
      return jobView(await enqueueSync({
        srcRemote: String(args.srcRemote || ""),
        srcPath: String(args.srcPath || ""),
        dstRemote: String(args.dstRemote || ""),
        dstPath: String(args.dstPath || ""),
        mode: args.mode === "copy" ? "copy" : "sync",
        dryRun: Boolean(args.dryRun),
        bwlimit: String(args.bwlimit || ""),
        include: String(args.include || ""),
        exclude: String(args.exclude || ""),
      }))
    case "get_job": {
      const job = dbGetJob(String(args.id || ""))
      if (!job) throw new Error("任务不存在")
      if (job.id === activeId) {
        const raw = await rc("core/stats", { group: job.id }).catch(() => null)
        if (raw) job.stats = pickStats(raw)
      }
      return jobView(job)
    }
    case "stop_job":
      return jobView(await stopJob(String(args.id || "")))
    case "retry_job":
      return jobView(await retryJob(String(args.id || "")))
    case "delete_job":
      dbDeleteJob(String(args.id || ""))
      return { ok: true }
    case "get_queue":
      return { queue: dbQueueJobs().map(jobView), active: activeId ? jobView(dbGetJob(activeId)!) : null }
    case "get_history":
      return { jobs: listHistory(Number(args.limit || 50), args.status ? (String(args.status) as JobStatus) : undefined) }
    case "get_errors":
      return { errors: tailErrors(Number(args.limit || 40)) }
    case "get_dashboard":
      return { ...dbDashboard(), active: activeId ? jobView(dbGetJob(activeId)!) : null, queue: dbQueueJobs().map(jobView) }
    case "get_settings":
      return settings
    case "update_settings":
      return dbSaveSettings(args as Partial<Settings>)
    case "mkdir":
      return await mkdirEntry(String(args.remote || ""), String(args.path || ""), String(args.name || ""))
    case "delete_entry":
      return await deleteEntry(String(args.remote || ""), String(args.path || ""))
    case "about_remote":
      return await aboutRemote(String(args.remote || ""))
    case "list_schedules":
      return { schedules: dbListSchedules() }
    case "create_schedule":
      return createSchedule({
        name: args.name ? String(args.name) : undefined,
        srcRemote: String(args.srcRemote || ""),
        srcPath: String(args.srcPath || ""),
        dstRemote: String(args.dstRemote || ""),
        dstPath: String(args.dstPath || ""),
        mode: args.mode === "copy" ? "copy" : "sync",
        dryRun: Boolean(args.dryRun),
        bwlimit: String(args.bwlimit || ""),
        include: String(args.include || ""),
        exclude: String(args.exclude || ""),
        intervalMinutes: Number(args.intervalMinutes || 60),
        enabled: args.enabled !== false,
      })
    case "delete_schedule":
      dbDeleteSchedule(String(args.id || ""))
      return { ok: true }
    case "run_schedule": {
      const item = dbGetSchedule(String(args.id || ""))
      if (!item) throw new Error("计划不存在")
      return jobView(await enqueueSchedule(item, true))
    }
    case "get_diagnostics":
      return await diagnosticsPayload()
    default:
      throw new Error(`未知 action: ${name}`)
  }
}

// ---------- 页面 API ----------

async function handleApi(request: Request, url: URL): Promise<Response | null> {
  const path = url.pathname
  if (!path.startsWith("/api/")) return null
  const method = request.method
  try {
    if (path === "/api/status" && method === "GET") {
      return json(refreshSnapshot())
    }
    if (path === "/api/events" && method === "GET") {
      return sseResponse(request)
    }
    if ((path === "/api/restart" || path === "/api/rc/restart") && method === "POST") {
      return json(await manualRestart())
    }
    if (path === "/api/dashboard" && method === "GET") {
      return json({
        ...dbDashboard(),
        active: activeId ? jobView(dbGetJob(activeId)!) : null,
        queue: dbQueueJobs().map(jobView),
      })
    }
    if (path === "/api/remotes/usage" && method === "GET") {
      return json({ usage: await usageAll() })
    }
    if (path === "/api/remotes" && method === "GET") {
      return json({ remotes: dbListRemotes() })
    }
    if (path === "/api/remotes" && method === "POST") {
      const body = await readBody(request)
      return json(await createRemote({ name: String(body.name || ""), path: String(body.path || "") }))
    }
    if (path.startsWith("/api/remotes/") && path.endsWith("/about") && method === "GET") {
      const name = decodeURIComponent(path.slice("/api/remotes/".length, -"/about".length))
      return json(await aboutRemote(name))
    }
    if (path.startsWith("/api/remotes/") && (method === "PATCH" || method === "DELETE")) {
      const name = decodeURIComponent(path.slice("/api/remotes/".length))
      if (method === "DELETE") {
        await deleteRemote(name)
        return json({ ok: true })
      }
      const body = await readBody(request)
      return json(await updateRemote(name, String(body.path || "")))
    }
    if (path === "/api/browse" && method === "GET") {
      return json(await browse(url.searchParams.get("remote") || "", url.searchParams.get("path") || ""))
    }
    if (path === "/api/mkdir" && method === "POST") {
      const body = await readBody(request)
      return json(await mkdirEntry(String(body.remote || ""), String(body.path || ""), String(body.name || "")))
    }
    if (path === "/api/delete" && method === "POST") {
      const body = await readBody(request)
      return json(await deleteEntry(String(body.remote || ""), String(body.path || "")))
    }
    if (path === "/api/text" && method === "GET") {
      return json(
        readTextFile(
          url.searchParams.get("remote") || "",
          url.searchParams.get("path") || "",
          Number(url.searchParams.get("max") || 256 * 1024),
        ),
      )
    }
    if (path === "/api/file" && method === "GET") {
      const target = fileTarget(url.searchParams.get("remote") || "", url.searchParams.get("path") || "")
      const name = target.abs.split("/").pop() || "file"
      const headers: Record<string, string> = {
        "content-type": target.mimeType,
        "content-length": String(target.size),
        "cache-control": "no-store",
      }
      if (url.searchParams.get("download") === "1") {
        headers["content-disposition"] = `attachment; filename*=UTF-8''${encodeURIComponent(name)}`
      }
      return new Response(Bun.file(target.abs), { headers })
    }
    if (path === "/api/sync" && method === "POST") {
      const body = await readBody(request)
      return json(jobView(await enqueueSync(body as Partial<SyncInput>)))
    }
    if (path === "/api/jobs" && method === "GET") {
      const limit = Number(url.searchParams.get("limit") || 50)
      const status = url.searchParams.get("status")
      return json({ jobs: listHistory(limit, status ? (status as JobStatus) : undefined), active: activeId })
    }
    if (path === "/api/queue" && method === "GET") {
      return json({ queue: dbQueueJobs().map(jobView), active: activeId ? jobView(dbGetJob(activeId)!) : null })
    }
    if (path.startsWith("/api/jobs/") && path.endsWith("/stop") && method === "POST") {
      const id = decodeURIComponent(path.slice("/api/jobs/".length, -"/stop".length))
      return json(jobView(await stopJob(id)))
    }
    if (path.startsWith("/api/jobs/") && path.endsWith("/retry") && method === "POST") {
      const id = decodeURIComponent(path.slice("/api/jobs/".length, -"/retry".length))
      return json(jobView(await retryJob(id)))
    }
    if (path.startsWith("/api/jobs/") && method === "GET") {
      const id = decodeURIComponent(path.slice("/api/jobs/".length))
      const job = dbGetJob(id)
      if (!job) return json({ error: "任务不存在" }, 404)
      if (job.id === activeId) {
        const raw = await rc("core/stats", { group: job.id }).catch(() => null)
        if (raw) job.stats = pickStats(raw)
      }
      return json(jobView(job))
    }
    if (path.startsWith("/api/jobs/") && method === "DELETE") {
      const id = decodeURIComponent(path.slice("/api/jobs/".length))
      dbDeleteJob(id)
      return json({ ok: true })
    }
    if (path === "/api/history" && method === "GET") {
      return json({ jobs: listHistory(Number(url.searchParams.get("limit") || 100)) })
    }
    if (path === "/api/history" && method === "DELETE") {
      const result = db.run("DELETE FROM jobs WHERE status NOT IN ('running', 'queued')")
      return json({ ok: true, deleted: result.changes })
    }
    if (path === "/api/errors" && method === "GET") {
      return json({ errors: tailErrors(Number(url.searchParams.get("limit") || 40)) })
    }
    if (path === "/api/schedules" && method === "GET") {
      return json({ schedules: dbListSchedules() })
    }
    if (path === "/api/schedules" && method === "POST") {
      const body = await readBody(request)
      return json(createSchedule({
        name: body.name ? String(body.name) : undefined,
        srcRemote: String(body.srcRemote || ""),
        srcPath: String(body.srcPath || ""),
        dstRemote: String(body.dstRemote || ""),
        dstPath: String(body.dstPath || ""),
        mode: body.mode === "copy" ? "copy" : "sync",
        dryRun: Boolean(body.dryRun),
        bwlimit: String(body.bwlimit || ""),
        include: String(body.include || ""),
        exclude: String(body.exclude || ""),
        intervalMinutes: Number(body.intervalMinutes || 60),
        enabled: body.enabled !== false,
      }))
    }
    if (path.startsWith("/api/schedules/") && path.endsWith("/run") && method === "POST") {
      const id = decodeURIComponent(path.slice("/api/schedules/".length, -"/run".length))
      const item = dbGetSchedule(id)
      if (!item) return json({ error: "计划不存在" }, 404)
      return json(jobView(await enqueueSchedule(item, true)))
    }
    if (path.startsWith("/api/schedules/") && (method === "PATCH" || method === "DELETE")) {
      const id = decodeURIComponent(path.slice("/api/schedules/".length))
      if (method === "DELETE") {
        dbDeleteSchedule(id)
        return json({ ok: true })
      }
      const body = await readBody(request)
      return json(updateSchedule(id, body as Partial<Schedule>))
    }
    if (path === "/api/settings" && method === "GET") {
      return json(settings)
    }
    if (path === "/api/settings" && (method === "PUT" || method === "POST")) {
      const body = await readBody(request)
      const next = dbSaveSettings(body as Partial<Settings>)
      scheduleTick()
      return json(next)
    }
    if (path === "/api/diagnostics" && method === "GET") {
      return json(await diagnosticsPayload())
    }
    if (path === "/api/log" && method === "GET") {
      return json({ lines: logTail(Number(url.searchParams.get("lines") || 200)) })
    }
    if (path === "/api/config/export" && method === "GET") {
      return json({
        app: APP_ID,
        version: state.version,
        exportedAt: nowIso(),
        settings,
        remotes: dbListRemotes(),
        schedules: dbListSchedules(),
      })
    }
    if (path === "/api/config/import" && method === "POST") {
      const body = await readBody(request)
      let importedRemotes = 0
      let importedSchedules = 0
      const failed: string[] = []
      const remotes = Array.isArray(body.remotes) ? body.remotes : []
      for (const item of remotes) {
        const name = String(item?.name || "")
        const basePath = String(item?.basePath || item?.path || "")
        if (!name || !basePath) continue
        if (dbGetRemote(name)) continue
        try {
          await createRemote({ name, path: basePath })
          importedRemotes++
        } catch (error) {
          failed.push(`${name}: ${error instanceof Error ? error.message : String(error)}`)
        }
      }
      if (body.settings && typeof body.settings === "object") {
        dbSaveSettings(body.settings as Partial<Settings>)
      }
      const existingSchedules = new Set(dbListSchedules().map((item) => item.name))
      const schedules = Array.isArray(body.schedules) ? body.schedules : []
      for (const item of schedules) {
        const name = String(item?.name || "")
        if (!name || existingSchedules.has(name)) continue
        try {
          createSchedule({
            name,
            srcRemote: String(item.srcRemote || ""),
            srcPath: String(item.srcPath || ""),
            dstRemote: String(item.dstRemote || ""),
            dstPath: String(item.dstPath || ""),
            mode: item.mode === "copy" ? "copy" : "sync",
            dryRun: Boolean(item.dryRun),
            bwlimit: String(item.bwlimit || ""),
            include: String(item.include || ""),
            exclude: String(item.exclude || ""),
            intervalMinutes: Number(item.intervalMinutes || 60),
            enabled: false,
          })
          importedSchedules++
        } catch (error) {
          failed.push(`${name}: ${error instanceof Error ? error.message : String(error)}`)
        }
      }
      scheduleTick()
      return json({ ok: true, importedRemotes, importedSchedules, failed })
    }
    if (path === "/api/action" && method === "POST") {
      const body = await readBody(request)
      if (!body?.name) return json({ error: "缺少 action 名称" }, 400)
      try {
        const result = await runAction(String(body.name), (body.args || {}) as Record<string, unknown>)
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

// ---------- 静态文件与启动 ----------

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
  if (url.pathname === "/icon.svg") {
    const icon = join(HERE, "icon.svg")
    if (existsSync(icon)) {
      return new Response(Bun.file(icon), { headers: { "content-type": "image/svg+xml" } })
    }
  }
  if (url.pathname === "/favicon.ico") {
    return new Response(null, { status: 204 })
  }
  if (url.pathname === "/" || url.pathname === "/index.html" || !/\.[a-z0-9]+$/i.test(url.pathname)) {
    return serveIndex()
  }
  return new Response("Not found", { status: 404 })
}

function shutdown() {
  state.shuttingDown = true
  if (watchTimer) clearTimeout(watchTimer)
  for (const client of sseClients) {
    try {
      client.send("shutdown", { at: nowIso() })
    } catch {
      // ignore
    }
  }
  sseClients.clear()
  stopRcChild()
  try {
    db.close(false)
  } catch {
    // ignore
  }
  process.exit(0)
}

void ensureStarted()
  .then(() => {
    log("后端已就绪，开始处理队列")
    void pumpQueue()
  })
  .catch((error) => {
    state.phase = "error"
    state.message = "rclone 启动失败"
    state.error = error instanceof Error ? error.message : String(error)
    log(state.error)
  })

scheduleTick()

process.on("SIGTERM", shutdown)
process.on("SIGINT", shutdown)

export default {
  fetch: handle,
}








