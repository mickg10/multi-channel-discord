import { DEFAULT_SWARM } from './swarm-config.js'
import { MASTER_LIVENESS_MS, SwarmElection, type MasterCandidate } from './swarm-election.js'
import { MasterPosts, type MasterPost, type MasterAttachment } from './master-posts.js'
import type { ChannelMeta } from './types.js'

export const MASTER_SILENCE_MS = 180_000
export const MASTER_OVERDUE_MS = 600_000

export interface CoordinatorDeps<Connection> {
  candidates(swarm: string): readonly MasterCandidate[]
  fence(connection: Connection): void
  current(connection: Connection): boolean
  swarms(): readonly string[]
  paused(swarm: string): boolean
  enqueue(post: MasterPost, recipients: readonly string[], key: string, route: string, term?: number): void
  forget(key: string): void
  publish(post: MasterPost, kind: string, text: string, attempted: number | undefined, onAttempt: () => void, files?: readonly MasterAttachment[]): Promise<'published' | 'uncertain'>
  announce(swarm: string, text: string): Promise<void>
  report(error: unknown): void
}

export class SwarmCoordinator<Connection extends object> {
  readonly election: SwarmElection<Connection>
  private readonly pending = new Set<string>()
  private readonly retryAfter = new Map<string, number>()
  private readonly activity = new Map<string, { term: number; at: number }>()
  private readonly pausedAt = new Map<string, number>()
  private readonly pauseTime = new Map<string, number>()
  private readonly announcements = new Map<string, string>()
  private readonly startedAt: number

  constructor(private readonly posts: MasterPosts, private readonly deps: CoordinatorDeps<Connection>,
    private readonly clock = Date.now) {
    this.startedAt = clock()
    this.election = new SwarmElection({
      candidates: deps.candidates,
      load: swarm => posts.load(swarm),
      save: (swarm, record) => posts.save(swarm, record),
      fence: deps.fence,
      current: deps.current,
      change: (swarm, record) => {
        const count = [...posts.pending()].filter(post => post.swarm === swarm && !post.disposition).length
        this.announcements.set(swarm, `master: ${record.master ?? 'vacant'} (term ${record.term}), ${count} undisposed`)
      },
    }, this.startedAt)
  }

  enabled(swarm: string): boolean { return swarm !== DEFAULT_SWARM || this.deps.candidates(swarm).length > 0 }

  accept(swarm: string, id: string, text: string, meta: ChannelMeta, topic: boolean): string | undefined {
    const post = this.posts.get(swarm, id) ?? this.posts.put({ id, swarm, text, meta, at: this.clock(), topic })
    if (post.disposition || post.held || this.deps.paused(swarm)) return
    const now = this.clock()
    const master = this.election.view(swarm, now)
    if (master.state !== 'master') return
    this.offer(post, master.alias, master.term)
    return master.alias
  }

  get(swarm: string, id: string): MasterPost | undefined { return this.posts.get(swarm, id) }

  assign(swarm: string, id: string, owner: string, connection: Connection, term: number): string {
    const post = this.authorize(swarm, id, connection, term)
    if (post.disposition && post.disposition.kind !== 'assigned') throw new Error('already_disposed')
    const saved = post.disposition ? post : this.posts.put({
      ...post, disposition: { kind: 'assigned', recipients: [owner], at: this.clock() },
    })
    this.enqueueDisposition(saved)
    this.touch(swarm, connection)
    return (saved.disposition as { recipients: string[] }).recipients[0]!
  }

  release(post: MasterPost, recipients: string[]): void {
    const current = this.posts.get(post.swarm, post.id)
    if (!current || current.disposition) throw new Error('already_disposed')
    const saved = this.posts.put({
      ...current, disposition: { kind: 'fallback', recipients, at: this.clock() },
    })
    this.enqueueDisposition(saved)
  }

  answer(swarm: string, id: string, author: string, text: string, connection: Connection, term: number, files: MasterAttachment[] = []): void {
    const post = this.authorize(swarm, id, connection, term)
    if (post.disposition && post.disposition.kind !== 'answered') throw new Error('already_disposed')
    if (!post.disposition && !text.trim() && !files.length) throw new Error('empty_answer')
    const saved = post.disposition ? post : this.posts.put({
      ...post, disposition: { kind: 'answered', author, text, ...(files.length && { files }), at: this.clock() },
    })
    this.touch(swarm, connection)
    this.publishAnswer(saved)
  }

  private authorize(swarm: string, id: string, connection: Connection, term: number): MasterPost {
    if (this.deps.paused(swarm)) throw new Error('swarm_paused')
    this.election.authorize(swarm, connection, term, this.clock())
    const post = this.posts.get(swarm, id)
    if (!post || post.offered?.term !== term) throw new Error('unknown_master_post')
    return post
  }

  touch(swarm: string, connection: Connection): void {
    if (!this.election.registeredConnection(connection) || this.deps.paused(swarm)) return
    const winner = this.election.view(swarm, this.clock())
    if (winner.state === 'master' && winner.connection === connection) {
      this.activity.set(swarm, { term: winner.term, at: this.activeTime(swarm, this.clock()) })
    }
  }

  sweep(): void {
    const now = this.clock()
    const posts = [...this.posts.pending()]
    const swarms = new Set([...this.deps.swarms(), ...posts.map(post => post.swarm)])
    for (const swarm of swarms) {
      if (this.deps.paused(swarm)) {
        if (!this.pausedAt.has(swarm)) this.pausedAt.set(swarm, now)
        continue
      }
      const paused = this.pausedAt.get(swarm)
      if (paused !== undefined) {
        this.pauseTime.set(swarm, (this.pauseTime.get(swarm) ?? 0) + now - paused)
        this.pausedAt.delete(swarm)
      }
      if (!this.enabled(swarm)) continue
      try { this.sweepSwarm(swarm, posts.filter(post => post.swarm === swarm), now) } catch (err) { this.deps.report(err) }
    }
  }

  private activeTime(swarm: string, now: number): number { return now - (this.pauseTime.get(swarm) ?? 0) }

  private sweepSwarm(swarm: string, posts: MasterPost[], now: number): void {
    let master = this.election.view(swarm, now)
    const announcement = this.announcements.get(swarm)
    if (announcement) this.once(`announce:${swarm}`, async () => {
      await this.deps.announce(swarm, announcement)
      if (this.announcements.get(swarm) === announcement) this.announcements.delete(swarm)
    })
    const time = this.activeTime(swarm, now)
    let offers = 0
    for (const post of posts) {
      if (post.disposition?.kind === 'answered') { this.publishAnswer(post); continue }
      if (post.disposition) { this.enqueueDisposition(post); continue }
      if (post.held) {
        this.notice(post, 'vacant', `⏸ Queued: no live master for ${swarm}; reply !fallback to broadcast or @<seat>`)
        continue
      }
      if (master.state === 'vacant') {
        if (now - post.at >= MASTER_LIVENESS_MS) {
          const held = this.posts.put({ ...post, held: true })
          this.notice(held, 'vacant', `⏸ Queued: no live master for ${swarm}; reply !fallback to broadcast or @<seat>`)
        }
        continue
      }
      if (master.state !== 'master') continue
      if (post.offered?.term !== master.term) {
        if (offers++ < 25) this.offer(post, master.alias, master.term)
        continue
      }

      const seen = this.activity.get(swarm)
      const lastAction = seen?.term === master.term ? seen.at : Math.max(this.startedAt, post.offered.at)
      if (time - Math.max(post.offered.at, lastAction) >= MASTER_SILENCE_MS) {
        const source = master.alias
        if (!post.rotated?.includes(source)) {
          const next = this.election.rotate(swarm, new Set(post.rotated), now)
          if (next.term !== master.term) {
            const rotated = this.posts.put({ ...post, rotated: [...(post.rotated ?? []), source] })
            if (next.state === 'master') this.offer(rotated, next.alias, next.term)
            master = next
            break
          }
        }
        this.notice(post, 'silent', `Master has not disposed of post ${post.id} in ${swarm}. No eligible standby can take over.`)
      } else if (seen?.term === master.term && now - (post.firstOfferedAt ?? post.at) >= MASTER_OVERDUE_MS) {
        this.notice(post, 'overdue', `Post ${post.id} is still awaiting a disposition in ${swarm}.`)
      }
    }
  }

  private offer(post: MasterPost, alias: string, term: number): void {
    const key = JSON.stringify(['master-offer', post.swarm, post.id, term])
    if (post.offered?.term === term) { this.deps.forget(key); return }
    this.deps.enqueue(post, [alias], key, 'master', term)
    const now = this.clock()
    this.posts.put({ ...post, firstOfferedAt: post.firstOfferedAt ?? now, offered: { term, at: this.activeTime(post.swarm, now) } })
    this.deps.forget(key)
  }

  private enqueueDisposition(post: MasterPost): void {
    const d = post.disposition
    if (!d || d.kind === 'answered') return
    const key = `${d.kind}:${post.id}`
    if (d.enqueued) {
      this.deps.forget(key)
      if (d.kind === 'assigned') this.notice(post, 'assigned', `Assigned to ${d.recipients[0]}.`)
      return
    }
    this.deps.enqueue(post, d.recipients, key, d.kind)
    this.posts.put({ ...post, disposition: { ...d, enqueued: true } })
    this.deps.forget(key)
    if (d.kind === 'assigned') this.notice(post, 'assigned', `Assigned to ${d.recipients[0]}.`)
  }

  private notice(post: MasterPost, kind: string, text: string): void {
    const done = `${kind}:done`
    const prefix = `${kind}:attempt=`
    const current = this.posts.get(post.swarm, post.id)
    if (!current || current.notices?.includes(done)) return
    this.once(JSON.stringify([post.swarm, post.id, kind]), async () => {
      const savedAttempt = current.notices?.find(value => value.startsWith(prefix))
      const attempted = savedAttempt ? Number(savedAttempt.slice(prefix.length)) : undefined
      await this.deps.publish(post, kind, text, attempted, () => {
        if (savedAttempt) return
        const latest = this.posts.get(post.swarm, post.id)!
        this.posts.put({ ...latest, notices: [...(latest.notices ?? []), prefix + this.clock()] })
      })
      const latest = this.posts.get(post.swarm, post.id)!
      this.posts.put({ ...latest, notices: [...(latest.notices ?? []), done] })
    })
  }

  private publishAnswer(post: MasterPost): void {
    const d = post.disposition
    if (d?.kind !== 'answered' || d.published) return
    if (d.uncertain) {
      this.notice(post, 'uncertain', `Publication of the answer to ${post.id} is uncertain. Check chat history before retrying.`)
      return
    }
    this.once(JSON.stringify([post.swarm, post.id, 'answer']), async () => {
      const current = () => this.posts.get(post.swarm, post.id)!
      const update = (fields: Partial<typeof d>) => {
        const latest = current()
        const saved = latest.disposition as typeof d
        this.posts.put({ ...latest, disposition: { ...saved, ...fields } })
      }
      const text = `**[${d.author} → human]** ${d.text}`
      const sent = d.originPublished ? 'published' : await this.deps.publish(post, 'answer', text, d.attempted, () => {
        if (d.attempted === undefined) update({ attempted: this.clock() })
      }, d.files)
      if (sent === 'uncertain') { update({ uncertain: true }); return }
      if (!d.originPublished) update({ originPublished: true })
      if (!post.topic) { update({ published: true }); return }
      const copy = await this.deps.publish(post, 'answer-copy', text, d.copyAttempted, () => {
        if (d.copyAttempted === undefined) update({ copyAttempted: this.clock() })
      }, d.files)
      update(copy === 'published' ? { published: true } : { uncertain: true })
    })
  }

  private once(key: string, fn: () => Promise<void>): void {
    if (this.pending.has(key) || (this.retryAfter.get(key) ?? 0) > this.clock()) return
    this.pending.add(key)
    void fn().then(() => this.retryAfter.delete(key), err => {
      this.retryAfter.set(key, this.clock() + 5_000)
      this.deps.report(err)
    }).finally(() => this.pending.delete(key))
  }
}
