import { closeSync, fsyncSync, mkdirSync, openSync, readFileSync, renameSync, writeFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import type { MasterRecord } from './swarm-election.js'
import type { ChannelMeta } from './types.js'

export interface MasterAttachment { name: string; data: string }

export type MasterDisposition =
  | { kind: 'assigned' | 'fallback'; recipients: string[]; at: number; enqueued?: true }
  | { kind: 'answered'; author: string; text: string; files?: MasterAttachment[]; at: number; attempted?: number; originPublished?: true; copyAttempted?: number; published?: true; uncertain?: true }

export interface MasterPost {
  id: string
  swarm: string
  text: string
  meta: ChannelMeta
  at: number
  topic: boolean
  held?: true
  firstOfferedAt?: number
  offered?: { term: number; at: number }
  disposition?: MasterDisposition
  notices?: readonly string[]
  rotated?: readonly string[]
}

interface PauseClock {
  elapsed: number
  since?: number
}

type StoredMaster = MasterRecord & { clock?: PauseClock }

function read(file: string): string {
  try { return readFileSync(file, 'utf8') } catch (err) {
    if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err
    return ''
  }
}

function syncWrite(file: string, text: string, flags: 'a' | 'w'): void {
  const fd = openSync(file, flags, 0o600)
  try { writeFileSync(fd, text); fsyncSync(fd) } finally { closeSync(fd) }
}

function syncDir(dir: string): void {
  const fd = openSync(dir, 'r')
  try { fsyncSync(fd) } finally { closeSync(fd) }
}

export class MasterPosts {
  private appendFailed = false
  private readonly posts = new Map<string, MasterPost>()
  private readonly work = new Map<string, MasterPost>()
  private masters: Record<string, StoredMaster>
  private readonly file: string
  private readonly mastersFile: string

  constructor(private readonly dir: string) {
    mkdirSync(dir, { recursive: true })
    this.file = join(dir, 'master-posts.jsonl')
    this.mastersFile = join(dir, 'masters.json')
    this.masters = JSON.parse(read(this.mastersFile) || '{}')
    const journal = read(this.file)
    const committed = journal.slice(0, journal.lastIndexOf('\n') + 1)
    for (const line of committed.split('\n')) {
      if (!line) continue
      const item = JSON.parse(line) as MasterPost
      if (!item.id || !item.swarm || typeof item.text !== 'string') throw new Error('invalid_master_post_journal')
      this.apply(item)
    }
    if (journal !== committed) {
      syncWrite(this.file + '.tmp', committed, 'w')
      renameSync(this.file + '.tmp', this.file)
      syncDir(dir)
    }
  }

  private key(swarm: string, id: string): string { return JSON.stringify([swarm, id]) }
  get(swarm: string, id: string): MasterPost | undefined { return this.posts.get(this.key(swarm, id)) }
  pending(): Iterable<MasterPost> { return this.work.values() }

  private apply(post: MasterPost): void {
    const key = this.key(post.swarm, post.id)
    this.posts.set(key, post)
    const d = post.disposition
    const done = d?.kind === 'answered'
      ? d.published || (d.uncertain && post.notices?.includes('uncertain:done'))
      : d?.enqueued && (d.kind === 'fallback' || post.notices?.includes('assigned:done'))
    if (done) this.work.delete(key)
    else this.work.set(key, post)
  }
  private storedMaster(swarm: string): StoredMaster | undefined {
    return Object.hasOwn(this.masters, swarm) ? this.masters[swarm] : undefined
  }

  load(swarm: string): MasterRecord | undefined {
    const record = this.storedMaster(swarm)
    return record && { master: record.master, term: record.term }
  }

  syncPause(swarm: string, paused: boolean, now: number): void {
    const record = this.storedMaster(swarm)
    const clock = record?.clock ?? { elapsed: 0 }
    if (paused && clock.since === undefined) {
      this.writeMaster(swarm, { ...(record ?? { master: null, term: 0 }), clock: { ...clock, since: now } })
    } else if (!paused && clock.since !== undefined) {
      this.writeMaster(swarm, { ...record!, clock: { elapsed: clock.elapsed + Math.max(0, now - clock.since) } })
    }
  }

  activeTime(swarm: string, now: number): number {
    const clock = this.storedMaster(swarm)?.clock
    if (!clock) return now
    return now - clock.elapsed - (clock.since === undefined ? 0 : Math.max(0, now - clock.since))
  }

  save(swarm: string, record: MasterRecord): void {
    this.writeMaster(swarm, { ...this.storedMaster(swarm), ...record })
  }

  private writeMaster(swarm: string, record: StoredMaster): void {
    const next = { ...this.masters, [swarm]: record }
    syncWrite(this.mastersFile + '.tmp', JSON.stringify(next) + '\n', 'w')
    renameSync(this.mastersFile + '.tmp', this.mastersFile)
    syncDir(this.dir)
    this.masters = next
  }

  put(post: MasterPost): MasterPost {
    if (this.appendFailed) throw new Error('inbox_commit_failed')
    try {
      syncWrite(this.file, JSON.stringify(post) + '\n', 'a')
      if (!this.posts.size) syncDir(dirname(this.file))
    } catch {
      this.appendFailed = true
      throw new Error('inbox_commit_failed')
    }
    this.apply(post)
    return post
  }
}
