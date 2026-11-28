import { createHash } from 'node:crypto'
import { mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs'
import { dirname, join } from 'node:path'

export const AGENT_CHANNEL_DELAY_MS = 10 * 60_000
export const AGENT_CHANNEL_IDLE_MS = 7 * 24 * 60 * 60_000
const SWEEP_MS = 24 * 60 * 60_000
const MAX_AGENT_CHANNELS = 100

export interface AgentChannelsOptions {
  readonly delayMs?: number
  readonly idleMs?: number
}

export interface AgentChannelRegistration {
  name: string
  kind?: string
  host?: string
  swarm?: string
}

export interface AgentChannelOps {
  ensure(info: AgentChannelRegistration): Promise<string>
  update(id: string, info: AgentChannelRegistration, archived: boolean, archiveNote?: string): Promise<void>
}

interface ChannelState extends AgentChannelRegistration {
  lastSeen: number
  archived: boolean
  appliedName: string
  appliedTopic?: string
  appliedSwarm?: string
  archiveNote?: string
  manuallyArchived?: boolean
}

interface Candidate {
  info: AgentChannelRegistration
  since: number
}

export function agentChannelSlug(owner: string, collision = false): string {
  const slug = owner.toLowerCase().replace(/[^a-z0-9-]/g, '-').replace(/-+/g, '-').replace(/^-|-$/g, '')
  const suffix = createHash('sha256').update(owner).digest('hex').slice(0, 12)
  if (collision || !slug) return `a-${slug ? slug.slice(0, 77) + '-' : ''}${suffix}`
  return 'a-' + slug.slice(0, 90)
}

export function formatIdleDuration(idleMs: number): string {
  const dayMs = 24 * 60 * 60_000
  const hourMs = 60 * 60_000
  if (idleMs >= dayMs && idleMs % dayMs === 0) return `offline >${idleMs / dayMs}d`
  if (idleMs >= hourMs && idleMs % hourMs === 0) return `offline >${idleMs / hourMs}h`
  const secs = Math.max(1, Math.round(idleMs / 1000))
  return `offline >${secs}s`
}

export function agentChannelTopic(info: AgentChannelRegistration, archived = false, archiveNote?: string): string {
  const label = (value?: string) => typeof value === 'string' && /^[a-z0-9][a-z0-9._-]{0,62}$/i.test(value) ? value : 'unknown'
  const base = `Direct line to ${info.name} (${label(info.kind)}, ${label(info.host)})`
  if (!archived) return base
  const note = archiveNote?.trim() || 'archived'
  return `${base} — ARCHIVED (${note})`.slice(0, 1000)
}

function isMissingChannelError(err: unknown): boolean {
  if (!err || typeof err !== 'object') return false
  const e = err as { code?: unknown; status?: unknown; message?: unknown }
  if (e.code === 10003 || e.code === '10003' || e.status === 404) return true
  return typeof e.message === 'string' && /unknown channel|direct channel is unavailable/i.test(e.message)
}

export class AgentChannels {
  private readonly bindings = new Map<string, string>()
  private readonly states = new Map<string, ChannelState>()
  private readonly candidates = new Map<string, Candidate>()
  private readonly pendingArchives = new Set<string>()
  private readonly ownersFile?: string
  private readonly stateFile?: string
  private readonly delayMs: number
  private readonly idleMs: number
  private nextSweep = 0
  private busy = false
  private activeWork: Promise<void> | null = null

  constructor(
    stateDir?: string,
    now = Date.now(),
    private readonly configuredOwners?: ReadonlyMap<string, string>,
    options?: AgentChannelsOptions,
  ) {
    this.delayMs = options?.delayMs !== undefined && Number.isFinite(options.delayMs) && options.delayMs >= 0
      ? options.delayMs
      : AGENT_CHANNEL_DELAY_MS
    this.idleMs = options?.idleMs !== undefined && Number.isFinite(options.idleMs) && options.idleMs > 0
      ? options.idleMs
      : AGENT_CHANNEL_IDLE_MS
    if (!stateDir) return
    this.ownersFile = join(stateDir, 'agent-channels.json')
    this.stateFile = join(stateDir, 'agent-channel-activity.json')
    const states = this.read<ChannelState>(this.stateFile)
    for (const [id, owner] of Object.entries(this.read<string>(this.ownersFile))) {
      if (typeof owner !== 'string') continue
      this.bindings.set(id, owner)
      // An owner map without metadata should age from the time it was loaded.
      const saved: ChannelState | undefined = states[id]
      this.states.set(id, saved ? { ...saved, name: owner } : { name: owner, lastSeen: now, archived: false, appliedName: owner })
    }
  }

  private read<T>(file: string): Record<string, T> {
    try { return JSON.parse(readFileSync(file, 'utf8')) as Record<string, T> } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error
      return {}
    }
  }

  private save(path: string | undefined, map: ReadonlyMap<string, unknown>): void {
    if (!path) return
    mkdirSync(dirname(path), { recursive: true })
    const temp = path + '.tmp'
    writeFileSync(temp, JSON.stringify(Object.fromEntries(map), null, 2), { mode: 0o600 })
    renameSync(temp, path)
  }

  owner(id: string): string | undefined { return this.bindings.get(id) }
  hasOwner(name: string): boolean { return this.channelFor(name) !== undefined }

  private channelFor(name: string): string | undefined {
    for (const [id, owner] of this.bindings) if (owner === name) return id
    return undefined
  }

  register(info: AgentChannelRegistration, now = Date.now()): void {
    const id = this.channelFor(info.name)
    if (id) {
      const state = this.states.get(id)!
      const { manuallyArchived: _m, archiveNote: _a, ...rest } = state
      this.states.set(id, {
        ...rest,
        kind: info.kind ?? state.kind,
        host: info.host ?? state.host,
        ...(info.swarm !== undefined && { swarm: info.swarm }),
        lastSeen: now,
      })
      this.save(this.stateFile, this.states)
      return
    }
    const previous = this.candidates.get(info.name)
    if (previous) previous.info = info
    else this.candidates.set(info.name, { info, since: now })
  }

  disconnect(name: string, now = Date.now()): void {
    this.candidates.delete(name)
    const id = this.channelFor(name)
    if (id) {
      const state = this.states.get(id)!
      const { manuallyArchived: _m, ...rest } = state
      this.states.set(id, { ...rest, lastSeen: now })
      this.save(this.stateFile, this.states)
    }
  }

  rename(oldName: string, newName: string, now = Date.now(), newCandidateEligible = true): void {
    if (oldName === newName) return
    const candidate = this.candidates.get(oldName)
    this.candidates.delete(oldName)
    if (candidate) {
      candidate.info = { ...candidate.info, name: newName }
      if (newCandidateEligible) this.candidates.set(newName, candidate)
    }
    const id = this.channelFor(oldName)
    if (!id) return
    if (this.channelFor(newName)) {
      process.stderr.write(`agent channels: kept ${id} for ${oldName}; ${newName} already has a direct channel\n`)
      return
    }
    const bindings = new Map(this.bindings).set(id, newName)
    this.save(this.ownersFile, bindings)
    this.bindings.set(id, newName)
    const state = this.states.get(id)!
    this.states.set(id, { ...state, name: newName, lastSeen: now })
    this.save(this.stateFile, this.states)
  }

  private countForSwarm(swarm: string): number {
    let n = 0
    for (const state of this.states.values()) {
      if ((state.swarm ?? 'default') === swarm) n++
    }
    return n
  }

  async archiveNow(
    id: string,
    ops: Pick<AgentChannelOps, 'update'>,
    note: string,
    opts?: { readonly stayArchivedWhileOnline?: boolean },
  ): Promise<{ owner: string; swarm: string } | null> {
    while (this.activeWork) await this.activeWork
    if (this.configuredOwners?.has(id)) return null
    const owner = this.bindings.get(id)
    const state = this.states.get(id)
    if (!owner || !state) return null
    this.busy = true
    let release!: () => void
    this.activeWork = new Promise<void>(resolve => { release = resolve })
    try {
      const swarm = state.swarm ?? 'default'
      const info: AgentChannelRegistration = { ...state, name: owner }
      const archiveNote = note.trim() || 'archived by admin'
      const topic = agentChannelTopic(info, true, archiveNote)
      await ops.update(id, info, true, archiveNote)
      const current = this.states.get(id) ?? state
      const { manuallyArchived: _m, ...rest } = current
      this.states.set(id, {
        ...rest,
        archived: true,
        archiveNote,
        ...(opts?.stayArchivedWhileOnline && { manuallyArchived: true }),
        appliedName: owner,
        appliedTopic: topic,
        appliedSwarm: swarm,
      })
      this.save(this.stateFile, this.states)
      this.pendingArchives.delete(id)
      return { owner, swarm }
    } finally {
      this.busy = false
      this.activeWork = null
      release()
    }
  }

  async maintain(ops: AgentChannelOps, isOnline: (name: string) => boolean, now = Date.now()): Promise<void> {
    if (this.busy) return
    this.busy = true
    let release!: () => void
    this.activeWork = new Promise<void>(resolve => { release = resolve })
    try {
      const sweepInterval = Math.min(SWEEP_MS, this.idleMs)
      const sweep = now >= this.nextSweep
      if (sweep) this.nextSweep = now + sweepInterval
      for (const [id, state] of [...this.states]) {
        if (this.configuredOwners?.has(id)) continue
        const owner = this.bindings.get(id)
        if (!owner) continue
        const online = isOnline(owner)
        if (online && sweep) {
          state.lastSeen = now
          this.save(this.stateFile, this.states)
        }
        if (online) this.pendingArchives.delete(id)
        else if (!state.archived && now - state.lastSeen >= this.idleMs) this.pendingArchives.add(id)
        // A failed Discord update remains due on the next maintenance tick.
        const archived = online ? Boolean(state.manuallyArchived) : (state.archived || this.pendingArchives.has(id))
        const swarm = state.swarm ?? 'default'
        const info = { ...state, name: owner }
        const archiveNote = archived ? (state.archiveNote ?? formatIdleDuration(this.idleMs)) : undefined
        const topic = agentChannelTopic(info, archived, archiveNote)
        if (state.appliedName === owner && state.appliedTopic === topic && state.archived === archived && (state.appliedSwarm ?? 'default') === swarm) continue
        try {
          await ops.update(id, info, archived, archiveNote)
          const current = this.states.get(id)!
          const { archiveNote: _a, manuallyArchived: _m, ...rest } = current
          this.states.set(id, {
            ...rest,
            archived,
            ...(archived && archiveNote ? { archiveNote } : {}),
            ...(archived && current.manuallyArchived ? { manuallyArchived: true } : {}),
            appliedName: owner,
            appliedTopic: topic,
            appliedSwarm: swarm,
          })
          this.save(this.stateFile, this.states)
          this.pendingArchives.delete(id)
        } catch (err: unknown) {
          if (!archived && isMissingChannelError(err)) {
            try {
              const newId = await ops.ensure(info)
              if (newId === id || !this.bindings.has(newId)) {
                const bindings = new Map(this.bindings)
                bindings.delete(id)
                bindings.set(newId, owner)
                this.save(this.ownersFile, bindings)
                this.bindings.delete(id)
                this.bindings.set(newId, owner)
                const current = this.states.get(id) ?? state
                const { archiveNote: _a, manuallyArchived: _m, ...rest } = current
                this.states.delete(id)
                this.states.set(newId, {
                  ...rest,
                  name: owner,
                  lastSeen: now,
                  archived: false,
                  appliedName: owner,
                  appliedTopic: agentChannelTopic(info),
                  appliedSwarm: swarm,
                })
                this.save(this.stateFile, this.states)
                this.pendingArchives.delete(id)
                continue
              }
            } catch {
              // Fall through to standard error log so next tick retries.
            }
          }
          process.stderr.write(`agent channels: could not update channel ${id}\n`)
        }
      }
      for (const [name, candidate] of this.candidates) {
        if (!isOnline(name) || this.channelFor(name)) { this.candidates.delete(name); continue }
        const candSwarm = candidate.info.swarm ?? 'default'
        if (now - candidate.since < this.delayMs || this.countForSwarm(candSwarm) >= MAX_AGENT_CHANNELS) continue
        const info = candidate.info
        try {
          const id = await ops.ensure(info)
          if (this.bindings.has(id)) continue
          const currentName = candidate.info.name
          const owner = this.channelFor(currentName) ? info.name : currentName
          const bindings = new Map(this.bindings).set(id, owner)
          this.save(this.ownersFile, bindings)
          this.bindings.set(id, owner)
          this.states.set(id, {
            ...candidate.info,
            name: owner,
            lastSeen: now,
            archived: false,
            appliedName: info.name,
            appliedTopic: agentChannelTopic(info),
            appliedSwarm: info.swarm ?? 'default',
          })
          this.save(this.stateFile, this.states)
          this.candidates.delete(name)
          this.candidates.delete(currentName)
        } catch {
          process.stderr.write(`agent channels: could not provision direct channel for ${name}\n`)
        }
      }
    } finally {
      this.busy = false
      this.activeWork = null
      release()
    }
  }
}
