import { afterAll, describe, expect, test } from 'bun:test'
import { ChannelType } from 'discord.js'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { AGENT_CHANNEL_DELAY_MS, AgentChannels } from '../agent-channels.js'
import { Inboxes } from '../inboxes.js'
import { NameLeases } from '../name-leases.js'
import { Claims, NodeRegistry } from '../nodes.js'
import { ProjectHistory, SessionManager } from '../sessions.js'
import { Subscriptions } from '../subscriptions.js'
import { SwarmChannels, type GuildChannelLike, type GuildLike } from '../swarm-channels.js'
import { DEFAULT_SWARM, SEED_SWARM, SwarmConfig, parseSwarmConfig } from '../swarm-config.js'
import { SwarmJournal } from '../swarm-journal.js'
import {
  SEED_FAULT_RATE_LIMIT_MS,
  applySwarmConfigReload,
  createSwarmCoordinator,
  createWsHandlers,
  knownSwarm,
  reportSeedFault,
  resetBusRateLimit,
  resetSeedFaultRateLimit,
  type WsDeps,
  type WsLike,
} from '../ws.js'

const dirs: string[] = []
function tempDir(): string {
  const d = mkdtempSync(join(tmpdir(), 'seed-bridge-'))
  dirs.push(d)
  return d
}
afterAll(() => {
  for (const d of dirs) rmSync(d, { recursive: true, force: true })
})

const tick = (ms = 10) => new Promise(resolve => setTimeout(resolve, ms))

interface FakeChan extends GuildChannelLike {
  id: string
  name: string
  type: ChannelType
  parentId: string | null
  topic: string | null
  guildId: string
  edit(opts: { name?: string; parent?: string | null; topic?: string; reason?: string }): Promise<GuildChannelLike>
}

interface SentDiscord {
  chatId: string
  content: string
  suppressMentions: boolean
}

interface Peer {
  ws: WsLike
  frames: Record<string, unknown>[]
  send(frame: object): void
  close(): void
}

async function makeSeedWorld(cfgObj: unknown, opts: { withCoordinator?: boolean } = {}) {
  resetBusRateLimit()
  const dir = tempDir()
  const swarmConfig = SwarmConfig.fromObject(cfgObj)
  resetSeedFaultRateLimit(swarmConfig)

  let seq = 100
  const channels = new Map<string, FakeChan>()
  const sent: SentDiscord[] = []
  const makeChannel = (init: { id?: string; name: string; type?: ChannelType; parentId?: string | null; topic?: string | null }): FakeChan => {
    const ch: FakeChan = {
      id: init.id ?? String(++seq),
      name: init.name,
      type: init.type ?? ChannelType.GuildText,
      parentId: init.parentId ?? null,
      topic: init.topic ?? null,
      guildId: 'guild-1',
      async edit(editOpts) {
        if (editOpts.name !== undefined) ch.name = editOpts.name
        if (editOpts.parent !== undefined) ch.parentId = editOpts.parent
        if (editOpts.topic !== undefined) ch.topic = editOpts.topic
        channels.set(ch.id, ch)
        return ch
      },
    }
    channels.set(ch.id, ch)
    return ch
  }

  const bus = makeChannel({ id: 'bus', name: 'general' })
  const human = makeChannel({ id: 'human', name: 'human-questions' })

  const guild: GuildLike = {
    id: 'guild-1',
    channels: {
      cache: {
        get: id => channels.get(id),
        set: (id, ch) => { channels.set(id, ch as FakeChan) },
        values: () => channels.values(),
        get size() { return channels.size },
      },
      async fetch(id?: string) {
        if (id) return channels.get(id) ?? null
        return channels
      },
      async create(createOpts) {
        return makeChannel({
          name: createOpts.name,
          type: createOpts.type,
          parentId: createOpts.parent ?? null,
          topic: createOpts.topic ?? null,
        })
      },
    },
  }

  const sessions = new SessionManager(NameLeases.inStateDir(dir))
  const subs = Subscriptions.inStateDir(dir)
  const inboxes = Inboxes.inStateDir(dir)
  const claims = Claims.inStateDir(dir)
  const nodes = new NodeRegistry()
  const swarmJournal = SwarmJournal.inStateDir(dir)
  const agentChannels = new AgentChannels(dir)

  let depsRef!: WsDeps
  const swarmChannels = new SwarmChannels({
    config: swarmConfig,
    client: {
      channels: {
        cache: guild.channels.cache,
        fetch: async id => channels.get(id) ?? null,
      },
    },
    busChannelId: bus.id,
    humanChannelId: human.id,
    subs,
    agentChannels,
    knownSwarm: name => knownSwarm(depsRef, name),
  })

  const client = {
    channels: {
      cache: guild.channels.cache,
      fetch: async (id: string) => {
        const ch = channels.get(id)
        if (!ch) return null
        return {
          ...ch,
          isTextBased: () => ch.type === ChannelType.GuildText,
          send: async (payload: { content: string; allowedMentions?: { parse?: string[] } }) => {
            sent.push({
              chatId: id,
              content: payload.content,
              suppressMentions: Array.isArray(payload.allowedMentions?.parse) && payload.allowedMentions!.parse!.length === 0,
            })
            return { id: `msg-${sent.length}` }
          },
        }
      },
    },
  } as unknown as WsDeps['client']

  const channelOps = swarmChannels.createChannelOps(async () => guild)
  const coordinator = opts.withCoordinator ? createSwarmCoordinator(dir, () => depsRef) : undefined

  depsRef = {
    sessions,
    history: new ProjectHistory(dir),
    client,
    chatId: () => bus.id,
    chunkLimit: 2000,
    chunkMode: 'length',
    replyToMode: 'first',
    busChannelId: bus.id,
    humanChannelId: human.id,
    subs,
    channelOps,
    inboxes,
    nodes,
    claims,
    agentChannels,
    swarmConfig,
    swarmJournal,
    swarmChannels,
    coordinator,
    swarmGeneralChannel: swarm => swarmChannels.generalChannelId(swarm),
    seedBridgeChannel: () => swarmChannels.ensureSeedBridge(async () => guild),
  }

  await swarmChannels.onClientReady(guild)
  const handlers = createWsHandlers(depsRef)

  function connect(
    name: string,
    swarm: string,
    instanceId: string,
    extra: { role?: 'master'; mode?: 'push' | 'pull' } = {},
  ): Peer {
    const frames: Record<string, unknown>[] = []
    const ws: WsLike = {
      data: { sessionName: null, sendCallback: null },
      send(raw: string) { frames.push(JSON.parse(raw)) },
      close() { handlers.close(ws) },
    }
    const peer: Peer = {
      ws,
      frames,
      send(frame: object) { handlers.message(ws, JSON.stringify(frame)) },
      close() { handlers.close(ws) },
    }
    peer.send({ type: 'register', name, swarm, instanceId, projectPath: '/', ...extra })
    return peer
  }

  return { dir, deps: depsRef, swarmConfig, swarmChannels, channels, sent, connect, makeChannel, coordinator }
}

describe('§11 seed bridge, comms faults, and cross-swarm non-default candidates', () => {
  test('parser & registration allow non-default candidate in crossSwarm, keep home swarm, and grant cross-swarm addressing', async () => {
    const parsed = parseSwarmConfig({
      swarms: {
        seed: { candidates: [{ alias: 'claude@mac:seed/master', priority: 1 }] },
        cfd: { candidates: [{ alias: 'claude@mac:cfd/master', priority: 1 }] },
      },
      crossSwarm: ['claude@mac:seed/master', 'claude@mac:cfd/master', 'claude@mac:ops'],
    })
    expect(parsed.crossSwarm.has('claude@mac:cfd/master')).toBe(true)
    expect(parsed.candidateToSwarm.get('claude@mac:cfd/master')).toBe('cfd')

    const w = await makeSeedWorld({
      swarms: {
        seed: { candidates: [{ alias: 'claude@mac:seed/master', priority: 1 }] },
        cfd: { candidates: [{ alias: 'claude@mac:cfd/master', priority: 1 }] },
        test1: {},
      },
      crossSwarm: ['claude@mac:seed/master', 'claude@mac:cfd/master', 'claude@mac:ops'],
    }, { withCoordinator: true })

    // Registering cfd master in default or test1 is rejected with protected_alias
    const wrongHome = w.connect('claude@mac:cfd/master', 'agents', 'wrong-1', { role: 'master' })
    expect(wrongHome.frames.at(-1)).toEqual({ type: 'error', message: 'register rejected: protected_alias' })

    // Non-candidate crossSwarm alias still requires default
    const wrongOps = w.connect('claude@mac:ops', 'cfd', 'wrong-ops')
    expect(wrongOps.frames.at(-1)).toEqual({ type: 'error', message: 'register rejected: protected_alias' })

    // Registering cfd master in its home swarm 'cfd' succeeds and keeps home swarm 'cfd'
    const cfdMaster = w.connect('claude@mac:cfd/master', 'cfd', 'cfd-m1', { role: 'master' })
    expect(cfdMaster.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@mac:cfd/master', swarm: 'cfd' })
    expect(knownSwarm(w.deps, 'claude@mac:cfd/master')).toBe('cfd')

    // Config reload does NOT evict a crossSwarm candidate registered in its home swarm
    const snap = w.swarmConfig.snapshot()
    const closed = applySwarmConfigReload(w.deps, {
      prev: snap,
      next: snap,
      addedSwarms: [],
      removedSwarms: [],
      addedRetired: [],
      leftCandidates: new Set(),
      leftCrossSwarm: new Set(),
    })
    expect(closed).toEqual([])

    // Candidate stays excluded from #26 direct channels even though it is crossSwarm
    const createdDirect: string[] = []
    await w.deps.agentChannels!.maintain({
      async ensure(info) { createdDirect.push(info.name); return `d-${createdDirect.length}` },
      async update() {},
    }, () => true, Date.now() + AGENT_CHANNEL_DELAY_MS + 100)
    expect(createdDirect).not.toContain('claude@mac:cfd/master')

    // cfd master can address a seat in test1 across swarms!
    const t1Worker = w.connect('claude@mac:test1/w1', 'test1', 't1-1')
    cfdMaster.send({ type: 'busPost', to: 'claude@mac:test1/w1', text: 'hello from cfd master', requestId: 'r1' })
    await tick(30)
    expect(cfdMaster.frames.find(f => f.requestId === 'r1')).toMatchObject({ success: true })
    expect(t1Worker.frames).toContainEqual(expect.objectContaining({ type: 'message', content: 'hello from cfd master' }))
  })

  test('cross-swarm bus_post and channel_post mirror display-only to lazily created seed:bridge and wake no one', async () => {
    const w = await makeSeedWorld({
      swarms: {
        seed: { candidates: [{ alias: 'claude@mac:seed/master', priority: 1 }] },
        cfd: { candidates: [{ alias: 'claude@mac:cfd/master', priority: 1 }] },
        test1: {},
      },
      crossSwarm: ['claude@mac:seed/master', 'claude@mac:cfd/master', 'claude@mac:ops'],
    })

    // seed:bridge must NOT exist before the first cross-swarm post
    expect(w.swarmChannels.bridgeChannelId(SEED_SWARM)).toBeUndefined()

    const seedObserver = w.connect('claude@mac:seed/obs', 'seed', 's-obs')
    const cfdMaster = w.connect('claude@mac:cfd/master', 'cfd', 'c-m1')
    const cfdWorker = w.connect('claude@mac:cfd/w1', 'cfd', 'c-w1')
    const t1Worker = w.connect('claude@mac:test1/w1', 'test1', 't1-w1')
    const ops = w.connect('claude@mac:ops', 'agents', 'ops-1')

    // Same-swarm post (even involving a crossSwarm seat in its own swarm) does NOT create seed:bridge or mirror
    cfdMaster.send({ type: 'busPost', to: 'claude@mac:cfd/w1', text: 'same swarm msg', requestId: 'same-1' })
    await tick(30)
    expect(w.swarmChannels.bridgeChannelId(SEED_SWARM)).toBeUndefined()

    // Concurrent cross-swarm bus_posts lazily create exactly ONE seed:bridge channel
    cfdMaster.send({ type: 'busPost', to: 'claude@mac:test1/w1', text: 'cross bus 1', requestId: 'x-1' })
    t1Worker.send({ type: 'busPost', to: 'claude@mac:cfd/master', text: 'cross bus 2', requestId: 'x-2' })
    await tick(40)

    const bridgeChannels = [...w.channels.values()].filter(c => c.type === ChannelType.GuildText && c.name === 'bridge')
    expect(bridgeChannels).toHaveLength(1)
    const bridgeId = bridgeChannels[0]!.id
    expect(w.swarmChannels.bridgeChannelId(SEED_SWARM)).toBe(bridgeId)

    const bridgePosts = w.sent.filter(s => s.chatId === bridgeId)
    expect(bridgePosts).toContainEqual({
      chatId: bridgeId,
      content: '[claude@mac:cfd/master (cfd) → claude@mac:test1/w1 (test1)] cross bus 1',
      suppressMentions: true,
    })
    expect(bridgePosts).toContainEqual({
      chatId: bridgeId,
      content: '[claude@mac:test1/w1 (test1) → claude@mac:cfd/master (cfd)] cross bus 2',
      suppressMentions: true,
    })

    // Cross-swarm channel_post also mirrors to seed:bridge
    const cfdTopic = await w.deps.channelOps!.create('cfd-topic', 'topic', 'cfd')
    ops.send({ type: 'channelPost', channel: cfdTopic.id, swarm: 'cfd', to: 'claude@mac:cfd/w1', text: 'cross topic msg', requestId: 'x-3' })
    await tick(30)
    expect(w.sent.filter(s => s.chatId === bridgeId)).toContainEqual({
      chatId: bridgeId,
      content: '[claude@mac:ops (default) → claude@mac:cfd/w1 (cfd)] cross topic msg',
      suppressMentions: true,
    })

    // Display-only: seedObserver was woken by NONE of the bridged posts
    expect(seedObserver.frames.some(f => f.type === 'message')).toBe(false)
    expect(w.deps.inboxes!.list('claude@mac:seed/obs')).toEqual([])

    // Posting directly into seed:bridge does NOT re-mirror itself (loop guard)
    const beforeCount = w.sent.filter(s => s.chatId === bridgeId).length
    ops.send({ type: 'channelPost', channel: bridgeId, swarm: 'seed', text: 'direct note in bridge', requestId: 'x-loop' })
    await tick(30)
    const afterBridge = w.sent.filter(s => s.chatId === bridgeId)
    expect(afterBridge).toHaveLength(beforeCount + 1) // only the primary post, no second mirror copy
  })

  test('when seed swarm is not configured, cross-swarm posts and faults change nothing', async () => {
    const w = await makeSeedWorld({
      swarms: { cfd: {} },
      crossSwarm: ['claude@mac:ops'],
    })
    const ops = w.connect('claude@mac:ops', 'agents', 'o1')
    const cfd1 = w.connect('claude@mac:cfd/w1', 'cfd', 'c1')

    ops.send({ type: 'busPost', to: 'claude@mac:cfd/w1', text: 'hi cfd', requestId: 'r1' })
    w.connect('claude@mac:bad', 'nonexistent', 'b1')
    await tick(30)

    expect([...w.channels.values()].some(c => c.name === 'bridge')).toBe(false)
    expect(w.sent.some(s => s.content.includes('[router → seed]'))).toBe(false)
    expect(cfd1.frames).toContainEqual(expect.objectContaining({ type: 'message', content: 'hi cfd' }))
  })

  test('comms faults route to seed:human when no seed master is live, and to seed master when elected', async () => {
    const w = await makeSeedWorld({
      swarms: {
        seed: { candidates: [{ alias: 'claude@mac:seed/master', priority: 1 }] },
        cfd: {},
        test1: {},
      },
      crossSwarm: ['claude@mac:seed/master'],
    }, { withCoordinator: true })

    const seedHumanId = w.swarmChannels.humanChannelId(SEED_SWARM)!
    expect(seedHumanId).toBeDefined()

    // 1. No live seed master -> faults go to seed:human
    // unknown_swarm reject
    w.connect('claude@mac:rogue', 'bogus-swarm', 'rogue-1')
    // cross_swarm denial
    const cfdWorker = w.connect('claude@mac:cfd/w1', 'cfd', 'c1')
    cfdWorker.send({ type: 'busPost', swarm: 'test1', text: 'blocked', requestId: 'cs-1' })
    // undeliverable bounce (unresolvable target)
    cfdWorker.send({ type: 'busPost', to: 'claude@mac:cfd/missing', text: 'lost', requestId: 'u-1' })
    await tick(30)

    const humanFaults = w.sent.filter(s => s.chatId === seedHumanId && s.content.includes('[router → seed] comms fault'))
    expect(humanFaults.some(s => s.content.includes('(unknown_swarm, swarm=bogus-swarm)'))).toBe(true)
    expect(humanFaults.some(s => s.content.includes('(cross_swarm, swarm=cfd)'))).toBe(true)
    expect(humanFaults.some(s => s.content.includes('(undeliverable, swarm=cfd)'))).toBe(true)

    // 2. Elect live seed master -> subsequent faults go directly to seed master, NOT seed:human
    resetSeedFaultRateLimit(w.swarmConfig)
    const humanCountBefore = w.sent.filter(s => s.chatId === seedHumanId).length
    const seedMaster = w.connect('claude@mac:seed/master', 'seed', 'sm-1', { role: 'master' })
    expect(seedMaster.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@mac:seed/master', swarm: 'seed' })

    // Trigger undeliverable bounce via swarm move (recipient_moved):
    // connect mover in pull mode so the message stays queued in inbox until move.
    const mover = w.connect('claude@mac:mover', 'cfd', 'mv-1', { mode: 'pull' })
    cfdWorker.send({ type: 'busPost', to: 'claude@mac:mover', text: 'queued body secret', requestId: 'q-1' })
    await tick(30)
    mover.close()
    // Mover reconnects in test1 with same instanceId -> performSwarmMove bounces queued mail
    w.connect('claude@mac:mover', 'test1', 'mv-1')
    await tick(30)

    const masterFaults = seedMaster.frames.filter(
      f => f.type === 'message' && typeof f.content === 'string' && f.content.includes('[router → seed] comms fault'),
    )
    expect(masterFaults.some(f => String(f.content).includes('(undeliverable, swarm=cfd)') && String(f.content).includes('recipient_moved'))).toBe(true)
    // Never leaks queued message body
    expect(masterFaults.some(f => String(f.content).includes('queued body secret'))).toBe(false)
    // Did not post to seed:human since master is live
    expect(w.sent.filter(s => s.chatId === seedHumanId)).toHaveLength(humanCountBefore)
  })

  test('comms fault reporting is rate-limited to one notice per (kind, swarm) per 10 minutes', async () => {
    const w = await makeSeedWorld({
      swarms: { seed: {}, cfd: {}, test1: {} },
    })
    const seedHumanId = w.swarmChannels.humanChannelId(SEED_SWARM)!
    const t0 = 5_000_000

    expect(reportSeedFault(w.deps, 'cross_swarm', 'cfd', 'first', t0)).toBe(true)
    // Same (kind, swarm) within 10 min -> suppressed
    expect(reportSeedFault(w.deps, 'cross_swarm', 'cfd', 'second', t0 + SEED_FAULT_RATE_LIMIT_MS - 1)).toBe(false)
    // Different kind, same swarm -> allowed
    expect(reportSeedFault(w.deps, 'unknown_swarm', 'cfd', 'diff kind', t0 + 1_000)).toBe(true)
    // Same kind, different swarm -> allowed
    expect(reportSeedFault(w.deps, 'cross_swarm', 'test1', 'diff swarm', t0 + 2_000)).toBe(true)
    // Same (kind, swarm) at +10 min -> allowed again
    expect(reportSeedFault(w.deps, 'cross_swarm', 'cfd', 'after window', t0 + SEED_FAULT_RATE_LIMIT_MS)).toBe(true)

    await tick(20)
    const notices = w.sent.filter(s => s.chatId === seedHumanId && s.content.includes('[router → seed] comms fault'))
    expect(notices).toHaveLength(4)
    expect(notices.some(n => n.content.includes('second'))).toBe(false)
    expect(notices.some(n => n.content.includes('after window'))).toBe(true)
  })
})
