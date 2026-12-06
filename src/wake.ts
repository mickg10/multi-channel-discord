/**
 * Wake policy for the agent bus.
 *
 * Directed mail (exact session, a reply to that session, an explicit @all, a human
 * approval bound to a question) may wake. Everything else is a passive unread count:
 * the body stays in channel history and is not copied into the durable inbox.
 * A router restart therefore cannot replay chatter as wakes.
 */

import { mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs'
import { dirname } from 'node:path'

export type CostClass = 'cheap' | 'standard' | 'premium'

const COST_RANK: Record<CostClass, number> = { cheap: 0, standard: 1, premium: 2 }

export function isCostClass(value: unknown): value is CostClass {
  return value === 'cheap' || value === 'standard' || value === 'premium'
}

/** Exact session name only. A prefix, even a unique one, is not a delivery. */
export function resolveExact(to: string, names: readonly string[]): { ok: true; name: string } | { ok: false; error: string } {
  if (names.includes(to)) return { ok: true, name: to }
  const prefix = names.filter(n => n.startsWith(to))
  if (prefix.length === 0) return { ok: false, error: `No session named "${to}". Connected: ${names.join(', ') || '(none)'}` }
  return { ok: false, error: `"${to}" is not an exact session name. Matches: ${prefix.join(', ')}. Use the full name.` }
}

export function orderByCost(names: readonly string[], costOf: (name: string) => CostClass): string[] {
  return [...names].sort((a, b) => COST_RANK[costOf(a)] - COST_RANK[costOf(b)] || a.localeCompare(b))
}

/** Passive messages since this process started. Not durable: a restart drops the count and wakes nobody. */
export class Unread {
  private readonly counts = new Map<string, number>()
  /** Messages that did not start a turn. Bodies are not attached, so they add no prompt tokens here. */
  turnsAvoided = 0

  bump(names: readonly string[]): void {
    for (const name of names) {
      this.counts.set(name, (this.counts.get(name) ?? 0) + 1)
      this.turnsAvoided++
    }
  }

  count(name: string): number {
    return this.counts.get(name) ?? 0
  }

  /** Read and zero. The next check does not see the same chatter again. */
  take(name: string): number {
    const n = this.counts.get(name) ?? 0
    if (n) this.counts.set(name, 0)
    return n
  }
}

export class CostClasses {
  private readonly m = new Map<string, CostClass>()
  set(name: string, value: unknown): void {
    if (isCostClass(value)) this.m.set(name, value)
  }
  get(name: string): CostClass {
    return this.m.get(name) ?? 'standard'
  }
}

const CHANNEL_DISPATCH_HISTORY_LIMIT = 200

interface SavedHumanMail {
  content: string
  meta: Record<string, string | undefined>
  swarm: string
  channelDispatched?: true
}

/**
 * Recent human posts, partitioned per swarm and keyed by Discord message id (§4).
 * Channel-routed posts survive a router restart so a replacement dispatcher can re-deliver them.
 */
export class HumanMail {
  private readonly partitions = new Map<string, {
    items: Map<string, SavedHumanMail>
    ids: string[]
  }>()

  private readonly channelPosts = new Map<string, SavedHumanMail>()

  constructor(private readonly channelFile?: string) {
    if (!channelFile) return
    try {
      const rows: unknown = JSON.parse(readFileSync(channelFile, 'utf8'))
      if (!Array.isArray(rows)) throw new Error('invalid channel dispatch mail')
      for (const row of rows.slice(-CHANNEL_DISPATCH_HISTORY_LIMIT)) {
        if (typeof row?.content !== 'string' || typeof row.swarm !== 'string' ||
            typeof row.meta?.chat_id !== 'string' || typeof row.meta.message_id !== 'string' ||
            row.meta.from_human !== 'true' || row.channelDispatched !== true) {
          throw new Error('invalid channel dispatch mail')
        }
        this.channelPosts.set(row.meta.message_id, row)
      }
    } catch (error) {
      this.channelPosts.clear()
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
        process.stderr.write('discord: could not read channel dispatch mail\n')
      }
    }
  }

  markChannelDispatched(id: string, swarm: string, meta: Record<string, string | undefined>): void {
    const saved = this.partitions.get(swarm)?.items.get(id)
    if (!saved?.meta.chat_id) return
    saved.channelDispatched = true
    Object.assign(saved.meta, meta)
    this.channelPosts.set(id, saved)
    if (this.channelPosts.size > CHANNEL_DISPATCH_HISTORY_LIMIT) {
      this.channelPosts.delete(this.channelPosts.keys().next().value!)
    }
    if (!this.channelFile) return
    try {
      mkdirSync(dirname(this.channelFile), { recursive: true })
      const tmp = this.channelFile + '.tmp'
      writeFileSync(tmp, JSON.stringify([...this.channelPosts.values()]) + '\n', { mode: 0o600 })
      renameSync(tmp, this.channelFile)
    } catch {
      process.stderr.write('discord: could not save channel dispatch mail\n')
    }
  }

  remember(content: string, meta: { message_id?: string; from_human?: string }, swarm = 'default'): void {
    const id = meta.message_id
    if (!id || meta.from_human !== 'true') return
    let part = this.partitions.get(swarm)
    if (!part) { part = { items: new Map(), ids: [] }; this.partitions.set(swarm, part) }
    if (part.items.has(id)) return
    part.items.set(id, { content, meta: { ...meta }, swarm })
    part.ids.push(id)
    while (part.ids.length > 200) {
      const old = part.ids.shift()
      if (old) part.items.delete(old)
    }
  }

  get(id: string, swarm?: string): SavedHumanMail | undefined {
    const channelPost = this.channelPosts.get(id)
    if (channelPost && (swarm === undefined || channelPost.swarm === swarm)) return channelPost
    if (swarm !== undefined) return this.partitions.get(swarm)?.items.get(id)
    for (const part of this.partitions.values()) {
      const hit = part.items.get(id)
      if (hit) return hit
    }
    return undefined
  }
}

/** Last conversation id a session registered with. Kept after disconnect so a held approval can be stamped. */
export class Conversations {
  private readonly ids = new Map<string, string>()
  set(name: string, id: string): void {
    if (id) this.ids.set(name, id)
    else this.ids.delete(name)
  }
  get(name: string): string | undefined {
    return this.ids.get(name)
  }
}

/** One directed inbox line. question_id and in_reply_to stay visible so two short replies are not the same. */
export function formatInboxLine(m: { content: string; meta: { [key: string]: string | undefined }; at: string }): string {
  const from = m.meta.from ?? m.meta.user ?? 'unknown'
  const where = m.meta.source === 'agent-bus'
    ? `#${m.meta.channel ?? 'bus'} chat_id=${m.meta.chat_id ?? '?'}`
    : `chat ${m.meta.chat_id ?? '?'}`
  const ids = [
    m.meta.message_id ? `msg=${m.meta.message_id}` : '',
    m.meta.question_id ? `question_id=${m.meta.question_id}` : '',
    m.meta.in_reply_to ? `in_reply_to=${m.meta.in_reply_to}` : '',
  ].filter(Boolean).join(' ')
  const dispatch = m.meta.dispatch_reason ? `\nDispatch (${m.meta.dispatch_rule}): ${m.meta.dispatch_reason}` : ''
  return `[${m.meta.ts ?? m.at}] (${where}) from ${from}${ids ? ` ${ids}` : ''}:${dispatch}\n${m.content}`
}

/** Last time a session posted. Separate from "connected" and from inbox depth. */
export class Activity {
  private readonly posts = new Map<string, string>()
  markPost(name: string, at = new Date().toISOString()): void {
    this.posts.set(name, at)
  }
  lastPost(name: string): string | undefined {
    return this.posts.get(name)
  }
}

export interface WakeEmission {
  readonly name: string
  readonly messageId?: string
  readonly pending: number
  readonly cold: boolean
  readonly at: number
}

/** Test seam: every wake deliver() actually performed, with the id the recipient was given. */
export class WakeLog {
  readonly emissions: WakeEmission[] = []
  cold = 0
  piggyback = 0
  record(e: WakeEmission): void {
    this.emissions.push(e)
    if (e.cold) this.cold++
    else this.piggyback++
  }
  for(name: string): WakeEmission[] {
    return this.emissions.filter(e => e.name === name)
  }
}

/**
 * Cold wakes (a turn started for an idle session) per cost class, per window.
 * Human-addressed mail does not count. Over the cap the message stays in channel
 * history as unread and does not wake.
 */
export class WakeBudget {
  private readonly hits = new Map<string, number[]>()
  constructor(
    private readonly limits: Record<CostClass, number>,
    private readonly windowMs = 60 * 60 * 1000,
  ) {}

  allow(name: string, cost: CostClass, now = Date.now()): boolean {
    const limit = this.limits[cost]
    const recent = (this.hits.get(name) ?? []).filter(t => now - t < this.windowMs)
    if (recent.length >= limit) {
      this.hits.set(name, recent)
      return false
    }
    recent.push(now)
    this.hits.set(name, recent)
    return true
  }
}

export type LatchDecision = 'send' | 'hold' | 'skip'

/**
 * Single-flight tmux nudge. `hold` means a directed message arrived while a nudge
 * is unacked: it stays in the inbox and must not be dropped. `skip` means there is
 * nothing addressed, so an empty inbox must not start a turn.
 */
export function latchDecision(inFlight: boolean, pendingDirected: number): LatchDecision {
  if (pendingDirected <= 0) return 'skip'
  if (inFlight) return 'hold'
  return 'send'
}

/** Ack from check_inbox. A message that landed after the drain still nudges once. */
export function afterDrain(remainingDirected: number): { inFlight: false; nudge: boolean } {
  return { inFlight: false, nudge: remainingDirected > 0 }
}
