export const MASTER_LIVENESS_MS = 30_000

export interface MasterCandidate {
  readonly alias: string
  readonly priority: number
}

export interface MasterRecord {
  readonly master: string | null
  readonly term: number
}

export type ElectionView<Connection> =
  | { readonly state: 'master'; readonly alias: string; readonly term: number; readonly connection: Connection }
  | { readonly state: 'restart-hold'; readonly alias: string; readonly term: number }
  | { readonly state: 'vacant'; readonly term: number }

interface ElectionDeps<Connection> {
  readonly candidates: (swarm: string) => readonly MasterCandidate[]
  readonly load: (swarm: string) => MasterRecord | undefined
  /** Commit the term and holder synchronously before announcing or routing. */
  readonly save: (swarm: string, record: MasterRecord) => void
  readonly change: (swarm: string, record: MasterRecord) => void
  readonly fence: (connection: Connection) => void
  readonly current?: (connection: Connection, alias: string) => boolean
}

interface RegisteredCandidate<Connection> {
  readonly swarm: string
  readonly alias: string
  readonly connection: Connection
  readonly order: number
  lastSeen: number
}

interface SwarmElectionState<Connection> {
  record: MasterRecord
  heldUntil?: number
  holder?: RegisteredCandidate<Connection>
  contenders: Map<Connection, RegisteredCandidate<Connection>>
}

/** Owns candidate and connection state. Routing, durable posts, and WebSocket I/O stay in the router. */
export class SwarmElection<Connection extends object> {
  private readonly swarms = new Map<string, SwarmElectionState<Connection>>()
  private readonly registered = new Map<Connection, RegisteredCandidate<Connection>>()
  private readonly fenced = new WeakSet<Connection>()
  private order = 0

  constructor(private readonly deps: ElectionDeps<Connection>, private readonly startedAt = Date.now()) {}

  register(swarm: string, alias: string, connection: Connection, now = Date.now()): ElectionView<Connection> {
    if (this.fenced.has(connection)) throw new Error('fenced_connection')
    if (!this.priorities(swarm).has(alias)) throw new Error('not_master_candidate')
    const previous = this.registered.get(connection)
    if (previous && (previous.swarm !== swarm || previous.alias !== alias)) throw new Error('cross_swarm')
    if (!previous) {
      const candidate = { swarm, alias, connection, order: this.order++, lastSeen: now }
      this.registered.set(connection, candidate)
      this.group(swarm).contenders.set(connection, candidate)
    }
    return this.view(swarm, now)
  }

  pong(connection: Connection, now = Date.now()): void {
    const candidate = this.registered.get(connection)
    if (!candidate) return
    // A late pong cannot revive a candidate whose deadline already passed.
    if (now - candidate.lastSeen < MASTER_LIVENESS_MS) candidate.lastSeen = now
    this.view(candidate.swarm, now)
  }

  disconnect(connection: Connection, now = Date.now()): void {
    const candidate = this.registered.get(connection)
    if (!candidate) return
    this.remove(this.group(candidate.swarm), candidate)
    this.view(candidate.swarm, now)
  }

  demote(swarm: string, alias: string, now = Date.now()): ElectionView<Connection> {
    const group = this.group(swarm)
    if (group.heldUntil !== undefined && group.record.master === alias) group.heldUntil = undefined
    for (const candidate of group.contenders.values()) {
      if (candidate.alias === alias) {
        this.remove(group, candidate)
        this.fence(candidate.connection)
      }
    }
    return this.view(swarm, now)
  }

  holder(swarm: string): MasterRecord { return this.group(swarm).record }

  connection(swarm: string): Connection | undefined { return this.group(swarm).holder?.connection }

  registeredConnection(connection: Connection): boolean { return this.registered.has(connection) }

  rotate(swarm: string, exclude: ReadonlySet<string>, now = Date.now()): ElectionView<Connection> {
    const current = this.view(swarm, now)
    const group = this.group(swarm)
    if (current.state !== 'master') return current
    const winner = this.pick(group, this.priorities(swarm), candidate =>
      candidate.alias !== current.alias && !exclude.has(candidate.alias),
    )
    if (!winner) return current
    this.promote(swarm, group, winner)
    return this.elected(group, winner)
  }

  authorize(swarm: string, connection: Connection, term: number, now = Date.now()): void {
    const elected = this.view(swarm, now)
    if (elected.state !== 'master' || elected.connection !== connection || elected.term !== term) throw new Error('stale_term')
  }

  view(swarm: string, now = Date.now()): ElectionView<Connection> {
    const group = this.group(swarm)
    const priorities = this.priorities(swarm)
    for (const candidate of group.contenders.values()) {
      const expired = now - candidate.lastSeen >= MASTER_LIVENESS_MS
      const replaced = this.deps.current?.(candidate.connection, candidate.alias) === false
      if (!expired && !replaced && priorities.has(candidate.alias)) continue
      const wasHolder = group.holder === candidate
      this.remove(group, candidate)
      if (expired || replaced || wasHolder) this.fence(candidate.connection)
    }
    if (group.holder) return this.elected(group, group.holder)
    if (group.heldUntil !== undefined) {
      const held = group.record.master!
      if (now < group.heldUntil && priorities.has(held)) {
        const returning = [...group.contenders.values()].find(candidate => candidate.alias === held)
        if (!returning) return { state: 'restart-hold', alias: held, term: group.record.term }
        group.heldUntil = undefined
        group.holder = returning
        return this.elected(group, returning)
      }
      group.heldUntil = undefined
    }
    const winner = this.pick(group, priorities)
    if (winner || group.record.master !== null) this.promote(swarm, group, winner)
    return winner ? this.elected(group, winner) : { state: 'vacant', term: group.record.term }
  }

  private pick(group: SwarmElectionState<Connection>, priorities: Map<string, number>,
    eligible: (candidate: RegisteredCandidate<Connection>) => boolean = () => true): RegisteredCandidate<Connection> | undefined {
    return [...group.contenders.values()].filter(eligible).sort((a, b) =>
      priorities.get(a.alias)! - priorities.get(b.alias)! || a.order - b.order,
    )[0]
  }

  private promote(swarm: string, group: SwarmElectionState<Connection>, winner?: RegisteredCandidate<Connection>): void {
    const record = { master: winner?.alias ?? null, term: group.record.term + 1 }
    this.deps.save(swarm, record)
    group.record = record
    group.holder = winner
    this.deps.change(swarm, record)
  }

  private group(swarm: string): SwarmElectionState<Connection> {
    const existing = this.swarms.get(swarm)
    if (existing) return existing
    const record = this.deps.load(swarm) ?? { master: null, term: 0 }
    const group = { record, contenders: new Map(), ...(record.master !== null && { heldUntil: this.startedAt + MASTER_LIVENESS_MS }) }
    this.swarms.set(swarm, group)
    return group
  }

  private priorities(swarm: string): Map<string, number> {
    return new Map(this.deps.candidates(swarm).map(candidate => [candidate.alias, candidate.priority]))
  }

  private remove(group: SwarmElectionState<Connection>, candidate: RegisteredCandidate<Connection>): void {
    group.contenders.delete(candidate.connection)
    this.registered.delete(candidate.connection)
    if (group.holder === candidate) group.holder = undefined
  }

  private fence(connection: Connection): void {
    this.fenced.add(connection)
    this.deps.fence(connection)
  }

  private elected(group: SwarmElectionState<Connection>, candidate: RegisteredCandidate<Connection>): ElectionView<Connection> {
    return { state: 'master', alias: candidate.alias, term: group.record.term, connection: candidate.connection }
  }
}
