import { afterEach, expect, test } from 'bun:test'
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Inboxes, PUBLISH_TTL_MS } from '../inboxes.js'
import { MasterPosts } from '../master-posts.js'
import { Claims } from '../nodes.js'
import { ProjectHistory, SessionManager } from '../sessions.js'
import { SwarmConfig } from '../swarm-config.js'
import { MASTER_OVERDUE_MS, MASTER_SILENCE_MS } from '../swarm-coordinator.js'
import { SwarmJournal } from '../swarm-journal.js'
import type { ChannelMeta } from '../types.js'
import { applySwarmConfigReload, createSwarmCoordinator, createWsHandlers, releaseQueuedMasterPost, routeHumanBusMessage, type WsDeps, type WsLike } from '../ws.js'

const dirs: string[] = []
afterEach(() => {
  for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true })
})

const primary = 'claude@mac:pilot-master'
const standby = 'claude@nas642:pilot-master'
const worker = 'codex@mac:pilot-worker'
const tick = () => new Promise(resolve => setTimeout(resolve, 0))

function pilot(options: { stateDir?: string; configured?: boolean; start?: number; humanInPlaceSwarms?: string[]; failHumanCopy?: boolean } = {}) {
  const dir = options.stateDir ?? mkdtempSync(join(tmpdir(), 'swarm-pr4-'))
  if (!options.stateDir) dirs.push(dir)
  let clock = options.start ?? 100
  type DiscordPost = { content: string; reply?: { messageReference: string }; nonce?: string }
  const sent: Array<DiscordPost & { channelId: string }> = []
  const channel = (channelId: string) => ({
    isTextBased: () => true,
    send: async (payload: DiscordPost) => {
      if (options.failHumanCopy && channelId === 'test1-human') throw new Error('fixture copy failed')
      sent.push({ ...payload, channelId })
      return { id: String(sent.length) }
    },
    messages: { fetch: async () => sent.map(entry => ({
      content: entry.content, author: { id: 'bot' }, reference: { messageId: entry.reply?.messageReference },
    })) },
  })
  const classifyChannel = (id: string) => ({ kind: 'swarm', swarm: id.slice(0, id.lastIndexOf('-')) })
  const configPath = join(dir, 'swarms-config.json')
  const configData = {
    swarms: { test1: { candidates: [{ alias: primary, priority: 1 }, { alias: standby, priority: 2 }] }, other: {} },
  }
  if (options.configured !== false && !existsSync(configPath)) writeFileSync(configPath, JSON.stringify(configData))
  const config = new SwarmConfig(configPath)
  const coordinator = createSwarmCoordinator(dir, () => deps, () => clock)
  const deps: WsDeps = {
    now: () => clock,
    sessions: new SessionManager(),
    history: new ProjectHistory(dir),
    client: { isReady: () => true, user: { id: 'bot' }, channels: { fetch: async (id: string) => channel(id) } } as unknown as WsDeps['client'],
    chatId: () => null,
    chunkLimit: 2000, chunkMode: 'length', replyToMode: 'first',
    inboxes: Inboxes.inStateDir(dir),
    claims: new Claims(),
    swarmConfig: config,
    swarmJournal: new SwarmJournal(),
    busChannelId: 'default-general',
    ...(options.humanInPlaceSwarms && {
      humanInPlaceSwarms: new Set(options.humanInPlaceSwarms),
      humanChannelId: 'default-human',
      swarmChannels: {
        classifyChannel, resolveChannelSwarm: async (id: string) => classifyChannel(id),
        generalChannelId: (swarm: string) => swarm + '-general',
        humanChannelId: (swarm: string) => swarm + '-human',
        isSwarmReady: () => true, isSwarmCoreChannel: () => undefined,
      } as unknown as WsDeps['swarmChannels'],
      channelOps: {
        resolve: async (name: string, swarm: string) => ({ name, id: swarm + '-' + name }),
      } as unknown as WsDeps['channelOps'],
    }),
    dispatcher: worker,
    swarmGeneralChannel: swarm => swarm + '-general',
    coordinator,
  }
  const handlers = createWsHandlers(deps)
  function connect(name: string, swarm = 'test1', role?: string) {
    const messages: Array<{ type: string; data?: string; requestId?: string; success?: boolean; content?: string; meta?: ChannelMeta }> = []
    let closed = false
    const ws: WsLike = {
      data: { sessionName: null, sendCallback: null },
      send: raw => messages.push(JSON.parse(raw)),
      close: () => { closed = true },
    }
    handlers.open(ws)
    const send = (frame: Record<string, unknown>) => handlers.message(ws, JSON.stringify(frame))
    send({ type: 'register', projectPath: '/pilot', name, swarm, instanceId: name, ...(role && { role }) })
    return {
      ws, send, messages, closed: () => closed, work: () => messages.filter(message => message.type === 'message'),
      result: (id: string) => messages.find(message => message.requestId === id),
    }
  }
  function post(id: string, swarm = 'test1', text = 'Original operator work') {
    return routeHumanBusMessage(text, { message_id: id, chat_id: swarm + '-general', from_human: 'true' },
      deps.sessions, undefined, deps, swarm)
  }
  function pause(paused: boolean) {
    writeFileSync(configPath, JSON.stringify(paused ? { ...configData, paused: ['test1'] } : configData))
    const diff = config.reload()
    if (!diff) throw new Error('expected config to change')
    applySwarmConfigReload(deps, diff)
    coordinator.sweep()
  }
  return { sent, post, connect, handlers, coordinator, deps, dir, pause, time: (value: number) => { clock = value } }
}

test('test1 pilot queues independently, offers to its master, fences the old socket, then assigns exactly once', async () => {
  const p = pilot()
  const workerSocket = p.connect(worker)
  const other = p.connect('codex@mac:other-worker', 'other')
  const a = p.connect(primary, 'test1', 'master')
  const b = p.connect(standby, 'test1', 'master')
  expect(p.post('post-1')).toEqual([primary])
  const reply = { chat_id: 'test1-general', in_reply_to: 'post-1' }
  expect(releaseQueuedMasterPost('!fallback', reply, p.deps, 'test1')).toBe(false)
  expect(releaseQueuedMasterPost(`@${worker}`, reply, p.deps, 'test1')).toBe(false)
  expect(p.post('post-other', 'other')).toEqual([])
  expect(a.work().at(-1)?.meta).toMatchObject({ swarm: 'test1', term: '1' })
  expect(b.work()).toHaveLength(0)
  expect(other.work()).toHaveLength(0)

  p.time(25_000)
  p.handlers.pong(b.ws)
  p.time(30_100)
  p.handlers.sweep()
  expect(a.closed()).toBe(true)
  expect(b.work().map(message => message.meta?.message_id)).toEqual(['post-1'])
  expect(b.work()[0]?.meta?.term).toBe('2')
  const assign = { type: 'masterAssign', msgId: 'post-1', owner: worker }
  b.send({ ...assign, requestId: 'stale', term: 1 })
  expect(b.result('stale')).toMatchObject({ success: false, data: 'stale_term' })
  b.send({ ...assign, requestId: 'good', term: 2 })
  b.send({ ...assign, requestId: 'retry', term: 2 })
  expect(JSON.parse(b.result('retry')!.data!)).toEqual({ owner: worker, msgId: 'post-1' })
  expect(workerSocket.work().map(message => message.content)).toEqual(['Original operator work'])
  await tick()
  expect(p.sent.filter(message => message.reply?.messageReference === 'post-other')).toHaveLength(1)
})

test('policy A holds after 30s, accepts an in-channel explicit override, and keeps its audience across a restart', async () => {
  const p = pilot()
  const w = p.connect(worker)
  expect(p.post('post-2')).toEqual([])
  const reply = { chat_id: 'test1-general', in_reply_to: 'post-2' }
  expect(releaseQueuedMasterPost('!fallback', reply, p.deps, 'test1')).toBe(false)
  expect(releaseQueuedMasterPost(`@${worker}`, reply, p.deps, 'test1')).toBe(false)
  expect(p.coordinator.get('test1', 'post-2')?.disposition).toBeUndefined()
  p.time(30_100)
  p.handlers.sweep()
  await tick()
  p.handlers.sweep()
  expect(p.sent.filter(message => message.content.startsWith('⏸ Queued'))).toHaveLength(1)
  expect(w.work()).toHaveLength(0)

  const master = p.connect(primary, 'test1', 'master')
  expect(master.work()).toHaveLength(0)
  expect(releaseQueuedMasterPost('!fallback', { chat_id: 'other-general', in_reply_to: 'post-2' }, p.deps, 'other')).toBe(false)
  expect(releaseQueuedMasterPost(`@${worker}`, { chat_id: 'test1-general', in_reply_to: 'post-2' }, p.deps, 'test1')).toBe(true)
  expect(w.work().map(message => message.content)).toEqual(['Original operator work'])
  expect(master.work()).toHaveLength(0)
  const restarted = pilot({ stateDir: p.dir, start: PUBLISH_TTL_MS + 40_000 })
  const late = restarted.connect('codex@mac:late')
  restarted.connect(primary, 'test1', 'master')
  restarted.handlers.sweep()
  expect(late.work()).toHaveLength(0)
  expect(restarted.coordinator.get('test1', 'post-2')?.disposition).toMatchObject({ kind: 'fallback', recipients: [worker], enqueued: true })
})

test('fallback receipt survives a crash after inbox commit even after the normal publish TTL', () => {
  const p = pilot()
  p.post('recovery')
  const file = new MasterPosts(p.dir)
  const post = file.get('test1', 'recovery')!
  file.put({ ...post, disposition: { kind: 'fallback', recipients: [worker], at: 100 } })
  p.deps.inboxes!.commit([], {
    key: 'fallback:recovery', at: 100, durable: true,
    result: { publish_id: 'fallback:recovery', committed: [worker] },
  })
  const recovered = pilot({ stateDir: p.dir, start: PUBLISH_TTL_MS + 101 })
  const w = recovered.connect(worker)
  recovered.handlers.sweep()
  expect(w.work()).toHaveLength(0)
  expect(recovered.coordinator.get('test1', 'recovery')?.disposition).toMatchObject({ enqueued: true })
  expect(recovered.deps.inboxes!.publish('fallback:recovery')).toBeUndefined()
})

test('only successful current-term actions reset silence and an overdue post warns without auto-rotation', async () => {
  const p = pilot()
  const a = p.connect(primary, 'test1', 'master')
  const b = p.connect(standby, 'test1', 'master')
  p.post('silent')
  for (let offset = 20_000; offset <= MASTER_SILENCE_MS; offset += 20_000) {
    p.time(100 + offset)
    p.handlers.pong(a.ws)
    p.handlers.pong(b.ws)
    a.send({ type: 'listSessions', requestId: String(offset) })
  }
  p.handlers.sweep()
  expect(p.coordinator.election.holder('test1')).toEqual({ master: standby, term: 2 })
  expect(a.closed()).toBe(false)
  expect(b.work().at(-1)?.meta?.term).toBe('2')

  for (let offset = MASTER_SILENCE_MS + 20_000; offset <= MASTER_OVERDUE_MS; offset += 20_000) {
    p.time(100 + offset)
    p.handlers.pong(a.ws)
    p.handlers.pong(b.ws)
    b.send({ type: 'claim', requestId: 'work-' + offset, task: 'work-' + offset })
  }
  p.handlers.sweep()
  await tick()
  expect(p.coordinator.election.holder('test1')).toEqual({ master: standby, term: 2 })
  expect(p.sent.filter(message => message.content.includes('is still awaiting a disposition'))).toHaveLength(1)
})

test('no config preserves the default dispatcher and does not journal ordinary posts', () => {
  const p = pilot({ configured: false })
  const dispatcher = p.connect(worker, 'default')
  const other = p.connect('codex@mac:default-other', 'default')
  expect(p.post('legacy', 'default')).toEqual([worker])
  expect(dispatcher.work()).toHaveLength(1)
  expect(other.work()).toHaveLength(0)
  expect(p.coordinator.get('default', 'legacy')).toBeUndefined()
})

test('restarts hold the incumbent term even if standby reconnects first', async () => {
  const p = pilot()
  p.connect(primary, 'test1', 'master')
  await tick()
  const restarted = pilot({ stateDir: p.dir, start: 1000 })
  const b = restarted.connect(standby, 'test1', 'master')
  expect(restarted.post('during-restart')).toEqual([])
  expect(b.work()).toHaveLength(0)
  const a = restarted.connect(primary, 'test1', 'master')
  expect(a.work()[0]?.meta).toMatchObject({ message_id: 'during-restart', term: '1' })
  expect(restarted.coordinator.election.holder('test1')).toEqual({ master: primary, term: 1 })
  await tick()
})

test('listed swarms keep posts to human and coordinator answers in their original channel', async () => {
  for (const listed of [true, false]) {
    const p = pilot({ humanInPlaceSwarms: [listed ? 'test1' : 'other'] })
    const master = p.connect(primary, 'test1', 'master')
    const defaultWorker = p.connect('codex@mac:default-worker', 'default')
    master.send({ type: 'channelPost', channel: 'general', to: 'human', text: 'General reply', requestId: 'channel-general' })
    master.send({ type: 'busPost', to: 'human', text: 'Bus reply', requestId: 'bus-general' })
    master.send({ type: 'channelPost', channel: 'topic', to: 'human', text: 'Topic reply', requestId: 'topic' })
    defaultWorker.send({ type: 'channelPost', channel: 'general', to: 'human', text: 'Default reply', requestId: 'default' })
    await tick()
    expect(master.result('channel-general')?.success).toBe(true)
    expect(master.result('bus-general')?.success).toBe(true)
    expect(master.result('topic')?.success).toBe(true)
    expect(defaultWorker.result('default')?.success).toBe(true)
    const posts = (text: string) => p.sent.filter(message => message.content.endsWith(text))
    const general = listed ? 'test1-general' : 'test1-human'
    const prefix = `**[${primary} → human]**` + (listed ? '' : ' (from #general)')
    expect(posts('General reply')).toEqual([expect.objectContaining({ channelId: general, content: prefix + ' General reply' })])
    expect(posts('Bus reply')).toEqual([expect.objectContaining({ channelId: general, content: prefix + ' Bus reply' })])
    expect(posts('Topic reply').map(message => message.channelId).sort())
      .toEqual(listed ? ['test1-topic'] : ['test1-human', 'test1-topic'])
    expect(posts('Default reply').map(message => message.channelId)).toEqual(['default-human'])

    // Exercise topic copies and a saved general post marked for a coordinator copy.
    for (const channel of ['general', 'topic']) {
      const id = channel + '-answer'
      const chatId = 'test1-' + channel
      const answer = 'Coordinator answer for ' + channel
      p.coordinator.accept('test1', id, 'Question', { chat_id: chatId, channel, from_human: 'true' }, true)
      master.send({ type: 'busPost', requestId: id, to: 'human', answers: id, text: answer, term: 1 })
      expect(master.result(id)?.success).toBe(true)
      await tick()
      expect(posts(answer).map(message => message.channelId))
        .toEqual(listed ? [chatId] : [chatId, 'test1-human'])
      expect(p.coordinator.get('test1', id)?.disposition).toMatchObject({ kind: 'answered', published: true })
    }
  }
})

test('opting in suppresses a pending copy from before the routing policy changed', async () => {
  const before = pilot({ humanInPlaceSwarms: ['other'], failHumanCopy: true })
  const post = { type: 'channelPost', channel: 'topic', to: 'human', text: 'Private reply', publish_id: 'prior', requestId: 'prior' }
  const initial = before.connect(worker)
  initial.send(post)
  await tick()
  expect(JSON.parse(initial.result('prior')!.data!)).toMatchObject({ copy: 'failed' })
  expect(before.sent.map(message => message.channelId)).toEqual(['test1-topic'])

  const after = pilot({ stateDir: before.dir, humanInPlaceSwarms: ['test1'] })
  const sender = after.connect(worker)
  sender.send({ ...post, channel: 'general', requestId: 'retry' })
  await tick()
  expect(JSON.parse(sender.result('retry')!.data!)).toEqual({ publish_id: 'prior', committed: [] })
  expect(after.sent).toEqual([])

  const reopened = pilot({ stateDir: before.dir, humanInPlaceSwarms: ['other'] })
  const later = reopened.connect(worker)
  later.send({ ...post, requestId: 'retry-after-config-change' })
  await tick()
  expect(later.result('retry-after-config-change')?.success).toBe(true)
  expect(reopened.sent).toEqual([])
})

test('committed answers survive expired nonce replay without re-offer or blind duplicate', async () => {
  const p = pilot()
  const a = p.connect(primary, 'test1', 'master')
  p.post('answer-post')
  a.send({ type: 'busPost', requestId: 'answer', to: 'human', answers: 'answer-post', text: 'The answer.', term: 1 })
  expect(a.result('answer')?.success).toBe(true)
  await tick()
  expect(p.sent.filter(message => message.reply?.messageReference === 'answer-post').map(message => message.content))
    .toEqual([`**[${primary} → human]** The answer.`])
  const original = new MasterPosts(p.dir)
  const saved = original.get('test1', 'answer-post')!
  expect(saved.disposition).toMatchObject({ kind: 'answered', published: true })
  original.put({
    ...saved,
    disposition: { kind: 'answered', author: primary, text: 'The answer.', at: 100, attempted: 100 },
  })
  const reboot = pilot({ stateDir: p.dir, start: 75_000 })
  const b = reboot.connect(standby, 'test1', 'master')
  await tick()
  reboot.handlers.sweep()
  await tick()
  expect(b.work()).toHaveLength(0)
  expect(reboot.coordinator.get('test1', 'answer-post')?.disposition).toMatchObject({ kind: 'answered', uncertain: true })
  expect(reboot.sent.some(message => message.content.includes('The answer.'))).toBe(false)
  expect(reboot.sent.filter(message => message.content.includes('answer to answer-post is uncertain'))).toHaveLength(1)
})

test('a registered candidate cannot rename off its seat, and the election fences alias drift', () => {
  const p = pilot()
  const a = p.connect(primary, 'test1', 'master')
  const b = p.connect(standby, 'test1', 'master')
  for (const candidate of [a, b]) {
    candidate.send({ type: 'rename', requestId: 'rename', name: 'pilot-rename' })
    expect(candidate.result('rename')).toMatchObject({ success: false, data: 'cannot_rename_master_candidate' })
  }
  expect(p.coordinator.election.holder('test1')).toEqual({ master: primary, term: 1 })

  a.ws.data.sessionName = 'pilot-unexpected-name'
  p.handlers.sweep()
  expect(a.closed()).toBe(true)
  expect(p.coordinator.election.holder('test1')).toEqual({ master: standby, term: 2 })
})

test('pausing keeps live seats and excludes paused time from overdue supervision', async () => {
  const p = pilot()
  const a = p.connect(primary, 'test1', 'master')
  p.post('pause-post')
  const advance = (from: number, to: number, work: boolean) => {
    for (let at = from; at <= to; at += 20_000) {
      p.time(at)
      p.handlers.pong(a.ws)
      if (work) a.send({ type: 'claim', requestId: 'claim-' + at, task: 'claim-' + at })
      p.handlers.sweep()
    }
  }
  advance(20_100, 120_100, true)
  p.pause(true)
  expect(p.post('queued-during-pause')).toEqual([])
  advance(140_100, 720_100, false)
  expect(a.closed()).toBe(false)
  expect(a.messages.some(message => message.type === 'killed')).toBe(false)
  expect(p.coordinator.election.holder('test1')).toEqual({ master: primary, term: 1 })
  expect(a.work().map(message => message.meta?.message_id)).toEqual(['pause-post'])

  p.pause(false)
  expect(a.work().map(message => message.meta?.message_id)).toEqual(['pause-post', 'queued-during-pause'])
  advance(740_100, 1_180_100, true)
  await tick()
  expect(p.sent.some(message => message.content.includes('is still awaiting a disposition'))).toBe(false)
  advance(1_200_100, 1_200_100, true)
  await tick()
  expect(p.sent.filter(message => message.content.includes('Post pause-post is still awaiting a disposition'))).toHaveLength(1)
  expect(p.coordinator.election.holder('test1')).toEqual({ master: primary, term: 1 })
})

test('the active-time clock preserves an in-progress pause across router restart', () => {
  const p = pilot()
  const posts = new MasterPosts(p.dir)
  posts.syncPause('test1', true, 200)
  const reopened = new MasterPosts(p.dir)
  expect(reopened.activeTime('test1', 1000)).toBe(200)
  reopened.syncPause('test1', false, 1000)
  expect(reopened.activeTime('test1', 1200)).toBe(400)
  expect(reopened.load('test1')).toEqual({ master: null, term: 0 })
})
