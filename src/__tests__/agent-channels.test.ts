import { expect, test } from 'bun:test'
import { ChannelType } from 'discord.js'
import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { AgentChannels, AGENT_CHANNEL_DELAY_MS, AGENT_CHANNEL_IDLE_MS, agentChannelSlug, agentChannelTopic } from '../agent-channels.js'
import type { AgentChannelOps, AgentChannelRegistration } from '../agent-channels.js'
import { Inboxes } from '../inboxes.js'
import { ProjectHistory, SessionManager } from '../sessions.js'
import { Subscriptions } from '../subscriptions.js'
import { MAX_CHANNELS_PER_CATEGORY, SwarmChannels, type GuildChannelLike, type GuildLike } from '../swarm-channels.js'
import { SwarmConfig } from '../swarm-config.js'
import { channelSubscribers, createWsHandlers, directChannelOwner, onlineBusAgent, routeHumanBusMessage, type WsDeps, type WsLike } from '../ws.js'

const owner = 'codex@mac:study'
const observer = 'claude@mac:observer'
const now = 100_000
const registration = { name: owner, host: 'mac', kind: 'codex' }
const tick = () => new Promise(resolve => setTimeout(resolve, 0))

function discordOperations() {
  const channels = new Map<string, AgentChannelRegistration>()
  const creates: AgentChannelRegistration[] = []
  const updates: { id: string; info: AgentChannelRegistration; archived: boolean; archiveNote?: string }[] = []
  const ops: AgentChannelOps = {
    async ensure(info) {
      const found = [...channels].find(([, value]) => value.name === info.name)?.[0]
      if (found) return found
      creates.push(info)
      const id = 'direct-' + creates.length
      channels.set(id, info)
      return id
    },
    async update(id, info, archived, archiveNote) { updates.push({ id, info, archived, archiveNote }); channels.set(id, info) },
  }
  return { ops, creates, updates }
}

test('direct provisioning waits for continuous registration, persists, and applies renames in place', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'agent-channels-'))
  const fake = discordOperations()
  try {
    const channels = new AgentChannels(dir)
    channels.register(registration, now)
    await channels.maintain(fake.ops, () => true, now + AGENT_CHANNEL_DELAY_MS - 1)
    expect(fake.creates).toEqual([])
    channels.disconnect(owner, now + AGENT_CHANNEL_DELAY_MS - 1)
    channels.register(registration, now + AGENT_CHANNEL_DELAY_MS)
    await channels.maintain(fake.ops, () => true, now + AGENT_CHANNEL_DELAY_MS + 1)
    expect(fake.creates).toEqual([])
    await channels.maintain(fake.ops, () => true, now + 2 * AGENT_CHANNEL_DELAY_MS)
    expect(fake.creates).toEqual([registration])
    expect(agentChannelSlug(owner)).toBe('a-codex-mac-study')
    expect(agentChannelTopic(registration)).toBe('Direct line to codex@mac:study (codex, mac)')
    const json = () => JSON.parse(readFileSync(join(dir, 'agent-channels.json'), 'utf8'))
    expect(json()).toEqual({ 'direct-1': owner })

    const renamed = 'codex@mac:new-study'
    const restarted = new AgentChannels(dir)
    const afterCreate = now + 2 * AGENT_CHANNEL_DELAY_MS + 10_000
    restarted.register(registration, afterCreate)
    restarted.rename(owner, renamed, afterCreate + 1)
    expect(json()).toEqual({ 'direct-1': renamed })
    await new AgentChannels(dir).maintain(fake.ops, () => true, afterCreate + 2)
    expect(fake.creates).toHaveLength(1)
    expect(fake.updates).toEqual([{ id: 'direct-1', info: expect.objectContaining({ name: renamed }), archived: false, archiveNote: undefined }])
  } finally { rmSync(dir, { recursive: true, force: true }) }
})

test('archive keeps the binding and re-registration reactivates the same channel', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'agent-archive-'))
  const fake = discordOperations()
  try {
    const channels = new AgentChannels(dir)
    channels.register(registration, now)
    const created = now + AGENT_CHANNEL_DELAY_MS
    await channels.maintain(fake.ops, () => true, created)
    channels.disconnect(owner, created)
    const restarted = new AgentChannels(dir)
    await restarted.maintain(fake.ops, () => false, created + AGENT_CHANNEL_IDLE_MS)
    expect(restarted.owner('direct-1')).toBe(owner)
    expect(fake.updates.at(-1)).toMatchObject({ id: 'direct-1', archived: true })
    restarted.register(registration, created + AGENT_CHANNEL_IDLE_MS + 1)
    await restarted.maintain(fake.ops, () => true, created + AGENT_CHANNEL_IDLE_MS + 1)
    expect(fake.updates.at(-1)).toMatchObject({ id: 'direct-1', archived: false })
    expect(fake.creates).toHaveLength(1)
  } finally { rmSync(dir, { recursive: true, force: true }) }
})

test('the cap includes archived channels and a rename conflict leaves both bindings intact', async () => {
  const channels = new AgentChannels()
  const fake = discordOperations()
  for (let i = 0; i < 101; i++) channels.register({ name: 'candidate' + i }, now)
  await channels.maintain(fake.ops, () => true, now + AGENT_CHANNEL_DELAY_MS)
  expect(fake.creates).toHaveLength(100)
  channels.rename('candidate0', 'candidate1', now + AGENT_CHANNEL_DELAY_MS)
  expect(channels.owner('direct-1')).toBe('candidate0')
  expect(channels.owner('direct-2')).toBe('candidate1')
  expect(agentChannelSlug('x'.repeat(100)).length).toBe(92)
  expect(agentChannelSlug('codex@mac:study', true)).not.toBe(agentChannelSlug(owner))
})

function wsFixture(dir: string, extra: Partial<WsDeps> = {}) {
  const sends: { id: string; content: string }[] = []
  const deps: WsDeps = {
    sessions: new SessionManager(), history: new ProjectHistory(dir),
    inboxes: Inboxes.inStateDir(dir), agentChannels: new AgentChannels(dir), subs: new Subscriptions(),
    busChannelId: 'bus', humanChannelId: 'human-questions', dispatcher: observer,
    admins: new Set(['admin@mac']), channelOwners: new Map([['configured', 'owner@mac']]),
    client: { channels: { fetch: async (id: string) => ({
      isTextBased: () => true,
      send: async (message: { content: string }) => { sends.push({ id, content: message.content }); return { id: 'message' } },
    }) } } as unknown as WsDeps['client'],
    channelOps: {
      resolve: async ref => ({ id: ref, name: ref }),
      list: async () => [{ id: 'direct-1', name: 'a-codex-mac-study' }],
      create: async name => ({ id: name, name }),
    },
    chatId: () => null, replyToMode: 'first', chunkLimit: 2000, chunkMode: 'length', ...extra,
  }
  const h = createWsHandlers(deps)
  function register(name: string) {
    const frames: { type: string; requestId?: string; message?: string; success?: boolean; data?: string; content?: string }[] = []
    const ws: WsLike = { data: { sessionName: null, sendCallback: null }, send: raw => frames.push(JSON.parse(raw)) }
    const send = (frame: object) => h.message(ws, JSON.stringify(frame))
    send({ type: 'register', name, projectPath: '/' })
    return { frames, send, close: () => h.close(ws) }
  }
  return { deps, register, sends }
}

test('direct channel posts bypass the dispatcher, keep replies local and queue when the owner is offline', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'agent-route-'))
  try {
    const { deps, register, sends } = wsFixture(dir)
    const fake = discordOperations()
    const agent = register(owner)
    const dispatcher = register(observer)
    register(owner)
    register('admin@mac')
    register('owner@mac')
    register('human')
    const seen = Date.now() + AGENT_CHANNEL_DELAY_MS + 10
    await deps.agentChannels!.maintain(fake.ops, name => onlineBusAgent(deps, name), seen)
    expect(fake.creates.map(info => info.name)).toEqual([owner, observer])
    deps.subs!.add(observer, 'direct-1')
    expect(channelSubscribers(deps, 'direct-1')).toEqual([owner])
    const meta = { chat_id: 'direct-1', from_human: 'true', user: 'Mick' }
    expect(routeHumanBusMessage('status please', meta, deps.sessions, [observer], deps)).toEqual([owner])
    expect(agent.frames).toContainEqual(expect.objectContaining({ type: 'message', content: 'status please' }))
    expect(dispatcher.frames.some(frame => frame.type === 'message')).toBe(false)
    agent.send({ type: 'reply', text: 'my reply', chatId: 'direct-1', requestId: 'reply' })
    agent.send({ type: 'channelPost', text: 'private update', to: 'human', channel: 'direct-1', requestId: 'private' })
    dispatcher.send({ type: 'channelPost', text: 'wrong author', channel: 'direct-1', requestId: 'other' })
    dispatcher.send({ type: 'channelSubscribe', channel: 'direct-1', requestId: 'sub' })
    await tick()
    expect(sends).toEqual([
      { id: 'direct-1', content: '[codex@mac:study] my reply' },
      { id: 'direct-1', content: '**[codex@mac:study → human]** private update' },
    ])
    expect(dispatcher.frames.find(frame => frame.requestId === 'other')?.success).toBe(false)
    expect(dispatcher.frames.find(frame => frame.requestId === 'sub')?.data).toBe('direct_channel_managed')

    const overrides = { ...deps, channelOwners: new Map([['direct-1', observer]]) }
    expect(directChannelOwner(overrides, 'direct-1')).toBe(observer)
    expect(channelSubscribers(overrides, 'direct-1')).toEqual([observer])
    agent.close()
    expect(routeHumanBusMessage('@all stays here', meta, deps.sessions, [observer], deps)).toEqual([owner])
    expect(deps.inboxes!.list(owner).map(entry => entry.content)).toEqual(['@all stays here'])
    expect(dispatcher.frames.some(frame => frame.type === 'message')).toBe(false)
    expect(register(owner).frames).toContainEqual(expect.objectContaining({ type: 'message', content: '@all stays here' }))
  } finally { rmSync(dir, { recursive: true, force: true }) }
})

test('human-questions rejects agent posts without to=human and allows explicit human posts', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'human-guard-'))
  try {
    const { register, sends } = wsFixture(dir)
    const agent = register(owner)
    agent.send({ type: 'channelPost', text: 'internal', channel: 'human-questions', to: observer, requestId: 'internal' })
    agent.send({ type: 'channelPost', text: 'passive', channel: 'human-questions', requestId: 'passive' })
    agent.send({ type: 'reply', text: 'raw reply', chatId: 'human-questions', requestId: 'raw' })
    await tick()
    for (const id of ['internal', 'passive', 'raw']) {
      expect(agent.frames.find(frame => frame.requestId === id)).toMatchObject({
        success: false, data: expect.stringContaining('topic channel or #general'),
      })
    }
    expect(sends).toEqual([])
    agent.send({ type: 'channelPost', text: 'explicit human', channel: 'human-questions', to: 'human', requestId: 'human' })
    agent.send({ type: 'busPost', text: 'general human', to: 'human', requestId: 'general' })
    await tick()
    expect(sends.map(send => send.id)).toEqual(['human-questions', 'human-questions'])
    expect(agent.frames.find(frame => frame.requestId === 'human')?.success).toBe(true)
    expect(agent.frames.find(frame => frame.requestId === 'general')?.success).toBe(true)

    const sameChannel = wsFixture(dir, { busChannelId: 'human-questions' })
    const legacy = sameChannel.register(owner)
    legacy.send({ type: 'busPost', text: 'must not render', requestId: 'bus-guard' })
    expect(legacy.frames.find(frame => frame.requestId === 'bus-guard')).toMatchObject({ success: false })
    expect(sameChannel.sends).toEqual([])
  } finally { rmSync(dir, { recursive: true, force: true }) }
})

test('archive failure retries on the next maintenance tick', async () => {
  const channels = new AgentChannels()
  const fake = discordOperations()
  channels.register(registration, now)
  const created = now + AGENT_CHANNEL_DELAY_MS
  await channels.maintain(fake.ops, () => true, created)
  channels.disconnect(owner, created)
  let attempts = 0
  const flaky = {
    ...fake.ops,
    async update(id: string, info: AgentChannelRegistration, archived: boolean) {
      if (archived && ++attempts === 1) throw new Error('temporary Discord failure')
      await fake.ops.update(id, info, archived)
    },
  }
  await channels.maintain(flaky, () => false, created + AGENT_CHANNEL_IDLE_MS)
  expect(attempts).toBe(1)
  await channels.maintain(flaky, () => false, created + AGENT_CHANNEL_IDLE_MS + 5_000)
  expect(attempts).toBe(2)
  expect(fake.updates.at(-1)).toMatchObject({ archived: true })
})

interface MutableChannel {
  id: string
  name: string
  type: ChannelType
  parentId: string | null
  topic: string | null
  guildId: string
  edit(opts: { name?: string; parent?: string | null; topic?: string; reason?: string }): Promise<GuildChannelLike>
}

function fakeGuildFixture(dir: string, agentChannels: AgentChannels) {
  let seq = 100
  const map = new Map<string, MutableChannel>()
  const makeChannel = (init: { id?: string; name: string; type?: ChannelType; parentId?: string | null; topic?: string | null }): MutableChannel => {
    const ch: MutableChannel = {
      id: init.id ?? String(++seq),
      name: init.name,
      type: init.type ?? ChannelType.GuildText,
      parentId: init.parentId ?? null,
      topic: init.topic ?? null,
      guildId: 'guild-1',
      async edit(opts) {
        if (opts.name !== undefined) ch.name = opts.name
        if (opts.parent !== undefined) ch.parentId = opts.parent
        if (opts.topic !== undefined) ch.topic = opts.topic
        map.set(ch.id, ch)
        return ch
      },
    }
    map.set(ch.id, ch)
    return ch
  }
  const bus = makeChannel({ id: 'bus', name: 'general' })
  const guild: GuildLike = {
    id: 'guild-1',
    channels: {
      cache: {
        get: id => map.get(id),
        set: (id, ch) => { map.set(id, ch as MutableChannel) },
        values: () => map.values(),
        get size() { return map.size },
      },
      async fetch(id?: string) {
        if (id) return map.get(id) ?? null
        return map
      },
      async create(opts) {
        return makeChannel({
          name: opts.name,
          type: opts.type,
          parentId: opts.parent ?? null,
          topic: opts.topic ?? null,
        })
      },
    },
  }
  const swarmChannels = new SwarmChannels({
    config: SwarmConfig.inStateDir(dir),
    client: {
      channels: {
        cache: guild.channels.cache,
        fetch: async id => map.get(id) ?? null,
      },
    },
    busChannelId: bus.id,
    agentChannels,
    knownSwarm: () => 'default',
  })
  return {
    map,
    guild,
    swarmChannels,
    channelOps: swarmChannels.createChannelOps(async () => guild),
    agentChannelOps: swarmChannels.createAgentChannelOps(async () => guild),
  }
}

test('Agents category overflows at 48 into Agents 2 with lookup and ownership working across all Agents* categories', async () => {
  expect(MAX_CHANNELS_PER_CATEGORY).toBe(48)
  const dir = mkdtempSync(join(tmpdir(), 'agent-overflow-48-'))
  try {
    const agentChannels = new AgentChannels(dir)
    const { map, swarmChannels, channelOps, agentChannelOps } = fakeGuildFixture(dir, agentChannels)
    const t0 = 1_000_000
    for (let i = 1; i <= 50; i++) {
      agentChannels.register({ name: `claude@mac:seat-${i}`, kind: 'claude', host: 'mac' }, t0)
    }
    await agentChannels.maintain(agentChannelOps, () => true, t0 + AGENT_CHANNEL_DELAY_MS)

    const categories = [...map.values()].filter(c => c.type === ChannelType.GuildCategory)
    const agents1 = categories.find(c => c.name === 'Agents')
    const agents2 = categories.find(c => c.name === 'Agents 2')
    expect(agents1).toBeDefined()
    expect(agents2).toBeDefined()

    const inAgents1 = [...map.values()].filter(c => c.parentId === agents1!.id)
    const inAgents2 = [...map.values()].filter(c => c.parentId === agents2!.id)
    expect(inAgents1).toHaveLength(48)
    expect(inAgents2).toHaveLength(2)

    // Lookup and ownership work across both Agents and Agents 2
    const firstCh = await channelOps.resolve('a-claude-mac-seat-1')
    const overflowCh = await channelOps.resolve('a-claude-mac-seat-49')
    expect(firstCh).not.toBeNull()
    expect(overflowCh).not.toBeNull()
    expect(map.get(firstCh!.id)?.parentId).toBe(agents1!.id)
    expect(map.get(overflowCh!.id)?.parentId).toBe(agents2!.id)
    expect(agentChannels.owner(firstCh!.id)).toBe('claude@mac:seat-1')
    expect(agentChannels.owner(overflowCh!.id)).toBe('claude@mac:seat-49')
    expect(swarmChannels.classifyChannel(overflowCh!.id)).toEqual({ kind: 'swarm', swarm: 'default', archived: false })

    const listed = await channelOps.list()
    expect(listed.some(c => c.id === firstCh!.id)).toBe(true)
    expect(listed.some(c => c.id === overflowCh!.id)).toBe(true)

    // Re-adopting an existing channel in Agents 2 via ensure() reuses it instead of creating a duplicate
    const adoptedId = await agentChannelOps.ensure({ name: 'claude@mac:seat-49', kind: 'claude', host: 'mac' })
    expect(adoptedId).toBe(overflowCh!.id)
  } finally { rmSync(dir, { recursive: true, force: true }) }
})

test('10-minute registration delay gates provisioning and trailing -42 real seat gets a direct channel while collisions skip', async () => {
  expect(AGENT_CHANNEL_DELAY_MS).toBe(10 * 60_000)
  const dir = mkdtempSync(join(tmpdir(), 'agent-delay-42-'))
  try {
    const { deps, register } = wsFixture(dir)
    const fake = discordOperations()
    const realSeat = 'claude@nas642:src-42'
    const s1 = register(realSeat)
    // A second registration with the same name collides and is renamed (e.g. src-42-2) with collision=true
    const s2 = register(realSeat)
    expect(s1.frames.find(f => f.type === 'registered')).toMatchObject({ name: realSeat })
    const collidedName = (s2.frames.find(f => f.type === 'registered') as { name?: string } | undefined)?.name
    expect(collidedName).toBeDefined()
    expect(collidedName).not.toBe(realSeat)

    const t0 = Date.now()
    // Under 10 minutes: neither gets a channel
    await deps.agentChannels!.maintain(fake.ops, name => onlineBusAgent(deps, name), t0 + 9 * 60_000 + 59_000)
    expect(fake.creates).toEqual([])

    // At 10 minutes: real trailing -42 seat gets its direct channel; collided duplicate does not
    await deps.agentChannels!.maintain(fake.ops, name => onlineBusAgent(deps, name), t0 + AGENT_CHANNEL_DELAY_MS + 100)
    expect(fake.creates.map(c => c.name)).toEqual([realSeat])
    expect(agentChannelSlug(realSeat)).toBe('a-claude-nas642-src-42')
    expect(deps.agentChannels!.hasOwner(realSeat)).toBe(true)
    expect(deps.agentChannels!.hasOwner(collidedName!)).toBe(false)
  } finally { rmSync(dir, { recursive: true, force: true }) }
})

test('configurable idle limit archives with topic note, unarchives on return, and recreates if deleted on Discord', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'agent-idle-archive-'))
  try {
    const customIdleMs = 2 * 24 * 60 * 60_000
    const agentChannels = new AgentChannels(dir, 1_000_000, undefined, { idleMs: customIdleMs })
    const { map, agentChannelOps } = fakeGuildFixture(dir, agentChannels)
    const info: AgentChannelRegistration = { name: 'claude@mac:worker', kind: 'claude', host: 'mac' }
    const t0 = 1_000_000
    agentChannels.register(info, t0)
    const created = t0 + AGENT_CHANNEL_DELAY_MS
    await agentChannels.maintain(agentChannelOps, () => true, created)

    const chId = [...map.values()].find(c => c.name === 'a-claude-mac-worker')!.id
    expect(map.get(chId)!.topic).toBe('Direct line to claude@mac:worker (claude, mac)')

    // Disconnect and remain offline below custom idle limit -> still active
    agentChannels.disconnect(info.name, created)
    await agentChannels.maintain(agentChannelOps, () => false, created + customIdleMs - 1_000)
    const activeCat = [...map.values()].find(c => c.type === ChannelType.GuildCategory && c.name === 'Agents')!
    expect(map.get(chId)!.parentId).toBe(activeCat.id)

    // Cross custom idle limit -> moved to Agents (archived) with archive topic note
    await agentChannels.maintain(agentChannelOps, () => false, created + customIdleMs)
    const archCat = [...map.values()].find(c => c.type === ChannelType.GuildCategory && c.name === 'Agents (archived)')!
    expect(archCat).toBeDefined()
    expect(map.get(chId)!.parentId).toBe(archCat.id)
    expect(map.get(chId)!.topic).toBe('Direct line to claude@mac:worker (claude, mac) — ARCHIVED (offline >2d)')
    expect(agentChannels.owner(chId)).toBe(info.name)

    // Agent returns online -> unarchived back to Agents with clean active topic
    agentChannels.register(info, created + customIdleMs + 1_000)
    await agentChannels.maintain(agentChannelOps, () => true, created + customIdleMs + 1_000)
    expect(map.get(chId)!.parentId).toBe(activeCat.id)
    expect(map.get(chId)!.topic).toBe('Direct line to claude@mac:worker (claude, mac)')

    // If the channel is archived and then manually deleted on Discord, returning online recreates and rebinds it
    agentChannels.disconnect(info.name, created + customIdleMs + 2_000)
    await agentChannels.maintain(agentChannelOps, () => false, created + 2 * customIdleMs + 2_000)
    expect(map.get(chId)!.parentId).toBe(archCat.id)
    map.delete(chId)
    agentChannels.register(info, created + 2 * customIdleMs + 3_000)
    await agentChannels.maintain(agentChannelOps, () => true, created + 2 * customIdleMs + 3_000)
    const recreated = [...map.values()].find(c => c.name === 'a-claude-mac-worker')!
    expect(recreated).toBeDefined()
    expect(recreated.id).not.toBe(chId)
    expect(recreated.parentId).toBe(activeCat.id)
    expect(agentChannels.owner(chId)).toBeUndefined()
    expect(agentChannels.owner(recreated.id)).toBe(info.name)
  } finally { rmSync(dir, { recursive: true, force: true }) }
})

test('admin channel_archive archives a managed direct channel immediately while non-admin still gets direct_channel_managed', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'agent-admin-archive-'))
  try {
    const agentChannels = new AgentChannels(dir)
    const { map, channelOps, agentChannelOps } = fakeGuildFixture(dir, agentChannels)
    const { deps, register, sends } = wsFixture(dir, { agentChannels, channelOps, agentChannelOps })

    const junk = 'claude@mac:multi-channel-discord'
    const junkConn = register(junk)
    const admin = register('admin@mac')
    const regular = register(observer)

    const created = Date.now() + AGENT_CHANNEL_DELAY_MS + 100
    await agentChannels.maintain(agentChannelOps, name => onlineBusAgent(deps, name), created)
    const ch = [...map.values()].find(c => c.name === 'a-claude-mac-multi-channel-discord')!
    expect(ch).toBeDefined()
    expect(agentChannels.owner(ch.id)).toBe(junk)

    // Non-admin still gets direct_channel_managed
    regular.send({ type: 'channelArchive', channel: ch.name, requestId: 'non-admin-arch' })
    await tick()
    expect(regular.frames.find(f => f.requestId === 'non-admin-arch')).toMatchObject({
      success: false,
      data: 'direct_channel_managed',
    })

    // Env-pinned channelOwners override on a direct channel stays direct_channel_managed even for admin
    const pinnedOwners = new Map([[ch.id, 'owner@mac']])
    const pinnedWs = wsFixture(dir, { agentChannels, channelOps, agentChannelOps, channelOwners: pinnedOwners })
    const pinnedAdmin = pinnedWs.register('admin@mac')
    pinnedAdmin.send({ type: 'channelArchive', channel: ch.name, requestId: 'pinned-arch' })
    await tick()
    expect(pinnedAdmin.frames.find(f => f.requestId === 'pinned-arch')).toMatchObject({
      success: false,
      data: 'direct_channel_managed',
    })

    // Take junk seat offline, then admin archives its direct channel immediately
    junkConn.close()
    admin.send({ type: 'channelArchive', channel: ch.name, requestId: 'admin-arch' })
    await tick()
    const res = admin.frames.find(f => f.requestId === 'admin-arch')
    expect(res?.success).toBe(true)
    expect(JSON.parse(res!.data!)).toMatchObject({ id: ch.id, name: ch.name, archived: true, directOwner: junk })

    const archCat = [...map.values()].find(c => c.type === ChannelType.GuildCategory && c.name === 'Agents (archived)')!
    expect(archCat).toBeDefined()
    expect(map.get(ch.id)!.parentId).toBe(archCat.id)
    expect(map.get(ch.id)!.topic).toBe(`Direct line to ${junk} (claude, mac) — ARCHIVED (archived by admin@mac)`)
    expect(sends.some(s => s.id === ch.id && s.content.includes('ARCHIVED by admin@mac'))).toBe(true)

    // Stays archived across subsequent maintain() ticks and across router restart while offline
    const restarted = new AgentChannels(dir)
    await restarted.maintain(agentChannelOps, () => false, created + 5_000)
    expect(map.get(ch.id)!.parentId).toBe(archCat.id)
    expect(map.get(ch.id)!.topic).toContain('ARCHIVED (archived by admin@mac)')

    // Unarchives back to Agents with active topic if the agent returns online
    restarted.register({ name: junk, kind: 'claude', host: 'mac' }, created + 10_000)
    await restarted.maintain(agentChannelOps, () => true, created + 10_000)
    const activeCat = [...map.values()].find(c => c.type === ChannelType.GuildCategory && c.name === 'Agents')!
    expect(map.get(ch.id)!.parentId).toBe(activeCat.id)
    expect(map.get(ch.id)!.topic).toBe(`Direct line to ${junk} (claude, mac)`)
  } finally { rmSync(dir, { recursive: true, force: true }) }
})
