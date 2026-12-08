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
import { SEED_SWARM, SwarmConfig, parseSwarmConfig } from '../swarm-config.js'
import { SwarmJournal } from '../swarm-journal.js'
import {
  SEED_FAULT_GLOBAL_CAP,
  SEED_FAULT_MAX_CHARS,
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

async function makeSeedWorld(cfgObj: unknown, opts: { withCoordinator?: boolean; humanInPlaceSwarms?: ReadonlySet<string> } = {}) {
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
    humanInPlaceSwarms: opts.humanInPlaceSwarms,
    subs,
    agentChannels,
    knownSwarm: name => knownSwarm(depsRef, name),
  })

  const client = {
    user: { id: 'bot-1' },
    channels: {
      cache: guild.channels.cache,
      fetch: async (id: string) => {
        const ch = channels.get(id)
        if (!ch) return null
        return {
          ...ch,
          isTextBased: () => ch.type === ChannelType.GuildText || ch.type === ChannelType.PublicThread,
          send: async (payload: { content: string; allowedMentions?: { parse?: string[] } }) => {
            sent.push({
              chatId: id,
              content: payload.content,
              suppressMentions: Array.isArray(payload.allowedMentions?.parse) && payload.allowedMentions!.parse!.length === 0,
            })
            return { id: `msg-${sent.length}` }
          },
          messages: {
            fetch: async (arg?: string | { limit?: number }) => {
              const emptyAtts = Object.assign(new Map(), { map: () => [] })
              if (typeof arg === 'string') {
                return {
                  id: arg,
                  author: { id: 'bot-1', username: 'bot' },
                  content: 'bridged body',
                  attachments: emptyAtts,
                  react: async () => {},
                  edit: async () => {},
                }
              }
              return sent
                .filter(s => s.chatId === id)
                .map((s, i) => ({
                  id: `m-${i}`,
                  author: { username: 'bot' },
                  content: s.content,
                  createdAt: new Date(1_700_000_000_000 + i * 1000),
                  attachments: emptyAtts,
                }))
            },
          },
        }
      },
    },
  } as unknown as WsDeps['client']

  const channelOps = {
    ...swarmChannels.createChannelOps(async () => guild),
    async setTopic(id: string, topic: string) {
      const ch = channels.get(id)!
      const previousTopic = ch.topic
      ch.topic = topic
      return { id: ch.id, name: ch.name, topic: ch.topic, previousTopic }
    },
  }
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
    humanInPlaceSwarms: opts.humanInPlaceSwarms,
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

describe('§11 seed bridge, crossAddress isolation, reserved bridge, and fault controls', () => {
  test('human posts from a cross-swarm operator stay in an opted-in topic', async () => {
    const operator = 'claude@mac:ops'
    const w = await makeSeedWorld({
      swarms: { seed: {}, test1: {} },
      crossSwarm: [operator],
    }, { humanInPlaceSwarms: new Set(['test1']) })
    const peer = w.connect(operator, 'agents', 'operator')
    const generalId = w.swarmChannels.generalChannelId('test1')!
    const topic = w.makeChannel({ name: 'private-topic', parentId: w.channels.get(generalId)!.parentId })
    peer.send({ type: 'channelPost', channel: topic.id, to: 'human', text: 'Private human reply', requestId: 'private' })
    await tick(30)
    expect(peer.frames.find(frame => frame.requestId === 'private')?.success).toBe(true)
    expect(w.sent.filter(post => post.content.includes('Private human reply')).map(post => post.chatId)).toEqual([topic.id])
    expect(w.swarmChannels.bridgeChannelId(SEED_SWARM)).toBeUndefined()
  })

  test('Blocker 1: crossSwarm still rejects non-default candidates; crossAddress grants ONLY exact to=<name> across swarms', async () => {
    // crossSwarm MUST NOT include a non-default candidate
    expect(() => parseSwarmConfig({
      swarms: { cfd: { candidates: [{ alias: 'claude@mac:cfd/master', priority: 1 }] } },
      crossSwarm: ['claude@mac:cfd/master'],
    })).toThrow(/non-default swarm/)

    // crossAddress MAY include non-default candidates (masters)
    const parsed = parseSwarmConfig({
      swarms: {
        seed: { candidates: [{ alias: 'claude@mac:seed/master', priority: 1 }] },
        cfd: { candidates: [{ alias: 'claude@mac:cfd/master', priority: 1 }] },
      },
      crossAddress: ['claude@mac:seed/master', 'claude@mac:cfd/master'],
      crossSwarm: ['claude@mac:ops'],
    })
    expect(parsed.crossAddress.has('claude@mac:cfd/master')).toBe(true)
    expect(parsed.crossSwarm.has('claude@mac:cfd/master')).toBe(false)
    expect(parsed.candidateToSwarm.get('claude@mac:cfd/master')).toBe('cfd')

    const w = await makeSeedWorld({
      swarms: {
        seed: { candidates: [{ alias: 'claude@mac:seed/master', priority: 1 }] },
        cfd: { candidates: [{ alias: 'claude@mac:cfd/master', priority: 1 }] },
        test1: { candidates: [{ alias: 'claude@mac:test1/master', priority: 1 }] },
      },
      crossAddress: ['claude@mac:seed/master', 'claude@mac:cfd/master'],
      crossSwarm: ['claude@mac:ops'],
    }, { withCoordinator: true })

    // cfd master anchored to home swarm 'cfd'
    const wrongHome = w.connect('claude@mac:cfd/master', 'agents', 'wrong-1', { role: 'master' })
    expect(wrongHome.frames.at(-1)).toEqual({ type: 'error', message: 'register rejected: protected_alias' })
    const cfdMaster = w.connect('claude@mac:cfd/master', 'cfd', 'cfd-m1', { role: 'master' })
    expect(cfdMaster.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@mac:cfd/master', swarm: 'cfd' })
    expect(knownSwarm(w.deps, 'claude@mac:cfd/master')).toBe('cfd')

    const seedMaster = w.connect('claude@mac:seed/master', 'seed', 'seed-m1', { role: 'master' })
    const t1Worker = w.connect('claude@mac:test1/w1', 'test1', 't1-1')
    const cfdWorker = w.connect('claude@mac:cfd/w1', 'cfd', 'c1-1')

    // Config reload preserves cfdMaster in home swarm
    const snap = w.swarmConfig.snapshot()
    expect(applySwarmConfigReload(w.deps, {
      prev: snap, next: snap, addedSwarms: [], removedSwarms: [], addedRetired: [],
      leftCandidates: new Set(), leftCrossSwarm: new Set(), leftCrossAddress: new Set(),
    })).toEqual([])

    // Candidate stays excluded from #26 direct channels
    const createdDirect: string[] = []
    await w.deps.agentChannels!.maintain({
      async ensure(info) { createdDirect.push(info.name); return `d-${createdDirect.length}` },
      async update() {},
    }, () => true, Date.now() + AGENT_CHANNEL_DELAY_MS + 100)
    expect(createdDirect).not.toContain('claude@mac:cfd/master')

    // ALLOWED: exact to=<name> bus_post and channel_post across swarms (both directions)
    const cfdTopic = await w.deps.channelOps!.create('cfd-topic', 'topic', 'cfd')
    const t1Topic = await w.deps.channelOps!.create('t1-topic', 'topic', 'test1')
    cfdMaster.send({ type: 'busPost', to: 'claude@mac:test1/w1', text: 'bus hello from cfd master', requestId: 'ok-1' })
    cfdMaster.send({ type: 'channelPost', channel: cfdTopic.id, to: 'claude@mac:test1/w1', text: 'topic hello from cfd master', requestId: 'ok-2' })
    t1Worker.send({ type: 'busPost', to: 'claude@mac:cfd/master', text: 'bus reply to cfd master', requestId: 'ok-3' })
    t1Worker.send({ type: 'channelPost', channel: t1Topic.id, to: 'claude@mac:cfd/master', text: 'topic reply to cfd master', requestId: 'ok-4' })
    await tick(40)
    expect(cfdMaster.frames.find(f => f.requestId === 'ok-1')).toMatchObject({ success: true })
    expect(cfdMaster.frames.find(f => f.requestId === 'ok-2')).toMatchObject({ success: true })
    expect(t1Worker.frames.find(f => f.requestId === 'ok-3')).toMatchObject({ success: true })
    expect(t1Worker.frames.find(f => f.requestId === 'ok-4')).toMatchObject({ success: true })
    expect(t1Worker.frames).toContainEqual(expect.objectContaining({ type: 'message', content: 'bus hello from cfd master' }))
    expect(t1Worker.frames).toContainEqual(expect.objectContaining({ type: 'message', content: 'topic hello from cfd master' }))
    expect(cfdMaster.frames).toContainEqual(expect.objectContaining({ type: 'message', content: 'bus reply to cfd master' }))
    expect(cfdMaster.frames).toContainEqual(expect.objectContaining({ type: 'message', content: 'topic reply to cfd master' }))
    // Non-crossAddress seats STILL cannot address each other across swarms
    t1Worker.send({ type: 'busPost', to: 'claude@mac:cfd/w1', text: 'blocked', requestId: 'no-peer' })
    await tick(20)
    expect(t1Worker.frames.find(f => f.requestId === 'no-peer')).toMatchObject({ success: false })
    expect(cfdWorker.frames.some(f => f.type === 'message' && f.content === 'blocked')).toBe(false)

    // DENIED for crossAddress: no foreign reads, demote, channel admin, reply/react, or foreign swarm/all/human
    const t1GeneralId = w.swarmChannels.generalChannelId('test1')!
    cfdMaster.send({ type: 'masterDemote', swarm: 'seed', requestId: 'deny-demote' })
    cfdMaster.send({ type: 'fetchMessages', channel: t1GeneralId, requestId: 'deny-fetch' })
    cfdMaster.send({ type: 'downloadAttachment', chatId: t1GeneralId, messageId: 'm1', requestId: 'deny-dl' })
    cfdMaster.send({ type: 'channelList', swarm: 'test1', requestId: 'deny-list' })
    cfdMaster.send({ type: 'channelCreate', name: 'evil', swarm: 'test1', requestId: 'deny-create' })
    cfdMaster.send({ type: 'channelSubscribe', channel: t1Topic.id, requestId: 'deny-sub' })
    cfdMaster.send({ type: 'busPost', swarm: 'test1', to: 'all', text: 'no all', requestId: 'deny-all' })
    cfdMaster.send({ type: 'busPost', swarm: 'test1', to: 'human', text: 'no human', requestId: 'deny-human' })
    cfdMaster.send({ type: 'reply', chatId: t1Topic.id, text: 'no reply', requestId: 'deny-reply' })
    cfdMaster.send({ type: 'react', chatId: t1Topic.id, messageId: 'm1', emoji: '👍', requestId: 'deny-react' })
    cfdMaster.send({ type: 'listSessions', swarm: 'test1', requestId: 'deny-sessions' })
    await tick(30)

    expect(cfdMaster.frames.find(f => f.requestId === 'deny-demote')).toMatchObject({ success: false })
    for (const rid of ['deny-fetch', 'deny-dl', 'deny-list', 'deny-create', 'deny-sub', 'deny-all', 'deny-human', 'deny-reply', 'deny-react', 'deny-sessions']) {
      expect(cfdMaster.frames.find(f => f.requestId === rid)).toMatchObject({ success: false, data: 'cross_swarm' })
    }
    // seedMaster is still live and untouched
    expect(seedMaster.frames.some(f => f.type === 'error')).toBe(false)
  })

  test('Blocker 2: seed:bridge mirrors display-only, blocks non-seed reads (even crossSwarm), reserves channel, and drops human inbound', async () => {
    const w = await makeSeedWorld({
      swarms: {
        seed: { candidates: [{ alias: 'claude@mac:seed/master', priority: 1 }] },
        cfd: { candidates: [{ alias: 'claude@mac:cfd/master', priority: 1 }] },
        test1: {},
      },
      crossAddress: ['claude@mac:seed/master', 'claude@mac:cfd/master'],
      crossSwarm: ['claude@mac:ops'],
    })

    // seed:bridge does NOT exist before first cross-swarm post, AND agents cannot pre-create it
    expect(w.swarmChannels.bridgeChannelId(SEED_SWARM)).toBeUndefined()
    const seedObs = w.connect('claude@mac:seed/obs', 'seed', 's-obs')
    const ops = w.connect('claude@mac:ops', 'agents', 'ops-1')
    const cfdMaster = w.connect('claude@mac:cfd/master', 'cfd', 'c-m1')
    const t1Worker = w.connect('claude@mac:test1/w1', 'test1', 't1-w1')

    seedObs.send({ type: 'channelCreate', name: 'bridge', requestId: 'pre-create' })
    await tick(20)
    expect(seedObs.frames.find(f => f.requestId === 'pre-create')).toMatchObject({ success: false })
    expect(w.swarmChannels.bridgeChannelId(SEED_SWARM)).toBeUndefined()

    // Concurrent cross-swarm posts lazily create exactly ONE seed:bridge and mirror with header
    cfdMaster.send({ type: 'busPost', to: 'claude@mac:test1/w1', text: 'secret cross 1', requestId: 'x-1' })
    t1Worker.send({ type: 'busPost', to: 'claude@mac:cfd/master', text: 'secret cross 2', requestId: 'x-2' })
    await tick(40)

    const bridgeChannels = [...w.channels.values()].filter(c => c.type === ChannelType.GuildText && c.name === 'bridge')
    expect(bridgeChannels).toHaveLength(1)
    const bridgeId = bridgeChannels[0]!.id
    expect(w.swarmChannels.isSwarmCoreChannel(bridgeId)).toEqual({ swarm: 'seed', role: 'bridge' })

    const bridgePosts = w.sent.filter(s => s.chatId === bridgeId)
    expect(bridgePosts).toContainEqual({
      chatId: bridgeId,
      content: '[claude@mac:cfd/master (cfd) → claude@mac:test1/w1 (test1)] secret cross 1',
      suppressMentions: true,
    })
    expect(bridgePosts).toContainEqual({
      chatId: bridgeId,
      content: '[claude@mac:test1/w1 (test1) → claude@mac:cfd/master (cfd)] secret cross 2',
      suppressMentions: true,
    })

    // Non-seed callers (INCLUDING default crossSwarm operator!) CANNOT read seed:bridge or its threads
    const bridgeThread = w.makeChannel({ id: 'bridge-thread', name: 'thread-1', type: ChannelType.PublicThread, parentId: bridgeId })
    ops.send({ type: 'fetchMessages', channel: 'bridge', swarm: 'seed', requestId: 'ops-fetch' })
    ops.send({ type: 'downloadAttachment', chatId: bridgeId, messageId: 'm-0', requestId: 'ops-dl' })
    ops.send({ type: 'fetchMessages', channel: bridgeThread.id, requestId: 'ops-thread' })
    cfdMaster.send({ type: 'fetchMessages', channel: bridgeId, requestId: 'cfd-fetch' })
    await tick(30)
    for (const [peer, rid] of [[ops, 'ops-fetch'], [ops, 'ops-dl'], [ops, 'ops-thread'], [cfdMaster, 'cfd-fetch']] as const) {
      expect(peer.frames.find(f => f.requestId === rid)).toMatchObject({ success: false, data: 'cross_swarm' })
    }

    // seed members CAN read seed:bridge
    seedObs.send({ type: 'fetchMessages', channel: 'bridge', requestId: 'seed-fetch' })
    await tick(30)
    const seedRead = seedObs.frames.find(f => f.requestId === 'seed-fetch')
    expect(seedRead?.success).toBe(true)
    expect(String(seedRead?.data)).toContain('secret cross 1')

    // Even seed members CANNOT write, subscribe, unsubscribe, setTopic, archive, reply, react, edit, or askUser on seed:bridge
    seedObs.send({ type: 'channelPost', channel: bridgeId, text: 'no post', requestId: 'b-post' })
    seedObs.send({ type: 'reply', chatId: bridgeId, text: 'no reply', requestId: 'b-reply' })
    seedObs.send({ type: 'react', chatId: bridgeId, messageId: 'm-0', emoji: '👍', requestId: 'b-react' })
    seedObs.send({ type: 'editMessage', chatId: bridgeId, messageId: 'm-0', text: 'no edit', requestId: 'b-edit' })
    seedObs.send({ type: 'askUser', chatId: bridgeId, question: 'q?', options: [], requestId: 'b-ask' })
    seedObs.send({ type: 'channelSubscribe', channel: bridgeId, requestId: 'b-sub' })
    seedObs.send({ type: 'channelUnsubscribe', channel: bridgeId, requestId: 'b-unsub' })
    seedObs.send({ type: 'channelSetTopic', channel: bridgeId, topic: 'hijack', requestId: 'b-topic' })
    seedObs.send({ type: 'channelArchive', channel: bridgeId, requestId: 'b-arch' })
    await tick(30)
    for (const rid of ['b-post', 'b-reply', 'b-react', 'b-edit', 'b-ask', 'b-sub', 'b-unsub', 'b-topic', 'b-arch']) {
      expect(seedObs.frames.find(f => f.requestId === rid)).toMatchObject({ success: false })
    }

    // classifyInbound drops human posts in seed:bridge and its threads; sweep drops any stale subscription
    expect(await w.swarmChannels.classifyInbound(bridgeId, () => false)).toBe('drop')
    expect(await w.swarmChannels.classifyInbound(bridgeThread.id, () => false)).toBe('drop')
    w.deps.subs!.add('claude@mac:seed/obs', bridgeId)
    expect(w.swarmChannels.sweep().droppedSubs).toBe(1)
    expect(w.deps.subs!.subscribers(bridgeId)).toEqual([])

    // Display-only: seedObs was woken by NONE of the bridged posts
    expect(seedObs.frames.some(f => f.type === 'message')).toBe(false)
  })

  test('two default crossSwarm seats posting inside a foreign test1 channel mirror to seed:bridge (while default posts do not)', async () => {
    const w = await makeSeedWorld({
      swarms: {
        seed: {},
        test1: {},
      },
      crossSwarm: ['claude@mac:ops1', 'claude@mac:ops2'],
    })

    const ops1 = w.connect('claude@mac:ops1', 'agents', 'o1')
    const ops2 = w.connect('claude@mac:ops2', 'agents', 'o2')

    // Same-swarm post in default between two default crossSwarm seats -> NOT mirrored, bridge stays absent
    ops1.send({ type: 'busPost', to: 'claude@mac:ops2', text: 'default internal note', requestId: 'def-1' })
    await tick(30)
    expect(w.swarmChannels.bridgeChannelId(SEED_SWARM)).toBeUndefined()

    // Post between two default crossSwarm seats inside a foreign test1 topic channel -> MIRRORED to seed:bridge
    const t1Topic = await w.deps.channelOps!.create('t1-topic', 'topic', 'test1')
    ops1.send({ type: 'channelPost', channel: t1Topic.id, swarm: 'test1', to: 'claude@mac:ops2', text: 'ops coord in test1 topic', requestId: 't1-ch' })
    ops2.send({ type: 'busPost', swarm: 'test1', to: 'claude@mac:ops1', text: 'ops coord in test1 general', requestId: 't1-bus' })
    await tick(40)

    const bridgeId = w.swarmChannels.bridgeChannelId(SEED_SWARM)
    expect(bridgeId).toBeDefined()
    const bridgePosts = w.sent.filter(s => s.chatId === bridgeId)
    expect(bridgePosts).toContainEqual({
      chatId: bridgeId!,
      content: '[claude@mac:ops1 (default) → claude@mac:ops2 (test1)] ops coord in test1 topic',
      suppressMentions: true,
    })
    expect(bridgePosts).toContainEqual({
      chatId: bridgeId!,
      content: '[claude@mac:ops2 (default) → claude@mac:ops1 (test1)] ops coord in test1 general',
      suppressMentions: true,
    })
    expect(bridgePosts.some(p => p.content.includes('default internal note'))).toBe(false)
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

  test('Blocker 3: unknown_swarm keys on caller host:instanceId, enforces global cap 20/10m, truncates to 1800 chars, and respects paused seed', async () => {
    const w = await makeSeedWorld({
      swarms: {
        seed: { candidates: [{ alias: 'claude@mac:seed/master', priority: 1 }] },
        cfd: {},
        test1: {},
      },
      crossAddress: ['claude@mac:seed/master'],
    }, { withCoordinator: true })

    const seedHumanId = w.swarmChannels.humanChannelId(SEED_SWARM)!

    // 1. Same caller sending distinct bogus swarm names only emits ONE unknown_swarm fault per 10 min
    w.connect('claude@mac:rogue', 'bad-swarm-1', 'rogue-inst')
    w.connect('claude@mac:rogue', 'bad-swarm-2', 'rogue-inst')
    w.connect('claude@mac:rogue', 'bad-swarm-3', 'rogue-inst')
    await tick(30)
    const unknownFaults = w.sent.filter(s => s.chatId === seedHumanId && s.content.includes('(unknown_swarm,'))
    expect(unknownFaults).toHaveLength(1)
    expect(unknownFaults[0]!.content).toContain('bad-swarm-1')

    // 2. Truncation at 1,800 chars
    resetSeedFaultRateLimit(w.swarmConfig)
    const hugeDetail = 'x'.repeat(3_000)
    expect(reportSeedFault(w.deps, 'cross_swarm', 'cfd', hugeDetail, 1_000_000)).toBe(true)
    await tick(20)
    const truncated = w.sent.filter(s => s.chatId === seedHumanId).at(-1)!
    expect(truncated.content.length).toBe(SEED_FAULT_MAX_CHARS)
    expect(truncated.content.endsWith('…')).toBe(true)

    // 3. Global cap: at most 20 faults per 10 min total across distinct keys, then resumes after 10 min
    resetSeedFaultRateLimit(w.swarmConfig)
    const t0 = 5_000_000
    for (let i = 0; i < SEED_FAULT_GLOBAL_CAP; i++) {
      expect(reportSeedFault(w.deps, 'unknown_swarm', 'unknown', `f-${i}`, { now: t0 + i, rateKey: `host:${i}` })).toBe(true)
    }
    // 21st fault (even new kind + key!) is suppressed by global cap
    expect(reportSeedFault(w.deps, 'cross_swarm', 'cfd', 'over-cap', { now: t0 + 1_000 })).toBe(false)
    // After 10 min window passes, faults resume
    expect(reportSeedFault(w.deps, 'cross_swarm', 'cfd', 'after-window', { now: t0 + SEED_FAULT_RATE_LIMIT_MS })).toBe(true)
    await tick(20)

    // 4. Elected seed master receives faults directly when NOT paused, and receives undeliverable swarm-move bounce (metadata-only)
    resetSeedFaultRateLimit(w.swarmConfig)
    const seedMaster = w.connect('claude@mac:seed/master', 'seed', 'sm-1', { role: 'master' })
    const cfdWorker = w.connect('claude@mac:cfd/w1', 'cfd', 'c1')
    const mover = w.connect('claude@mac:mover', 'cfd', 'mv-1', { mode: 'pull' })
    const humanCountBefore = w.sent.filter(s => s.chatId === seedHumanId).length
    cfdWorker.send({ type: 'busPost', to: 'claude@mac:mover', text: 'queued body secret', requestId: 'q-1' })
    await tick(30)
    mover.close()
    w.connect('claude@mac:mover', 'test1', 'mv-1')
    await tick(30)

    const masterFaults = seedMaster.frames.filter(
      f => f.type === 'message' && typeof f.content === 'string' && f.content.includes('[router → seed] comms fault'),
    )
    expect(masterFaults.some(f => String(f.content).includes('(undeliverable, swarm=cfd)') && String(f.content).includes('recipient_moved'))).toBe(true)
    expect(masterFaults.some(f => String(f.content).includes('queued body secret'))).toBe(false)
    expect(w.sent.filter(s => s.chatId === seedHumanId)).toHaveLength(humanCountBefore)

    // 5. While seed is paused, faults do NOT wake a live seed master and post to seed:human only
    const pausedCfg = SwarmConfig.fromObject({
      swarms: {
        seed: { candidates: [{ alias: 'claude@mac:seed/master', priority: 1 }] },
        cfd: {},
      },
      paused: ['seed'],
      crossAddress: ['claude@mac:seed/master'],
    })
    const pausedDeps: WsDeps = { ...w.deps, swarmConfig: pausedCfg }
    const masterMsgsBeforePause = seedMaster.frames.filter(f => f.type === 'message').length
    expect(reportSeedFault(pausedDeps, 'cross_swarm', 'cfd', 'fault while seed paused', 9_000_000)).toBe(true)
    await tick(20)
    expect(seedMaster.frames.filter(f => f.type === 'message')).toHaveLength(masterMsgsBeforePause)
    expect(w.sent.some(s => s.chatId === seedHumanId && s.content.includes('fault while seed paused'))).toBe(true)
  })
})
