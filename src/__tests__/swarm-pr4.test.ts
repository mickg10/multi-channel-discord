import { afterEach, expect, test } from 'bun:test'
import { mkdtempSync, rmSync } from 'node:fs'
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
import { createSwarmCoordinator, createWsHandlers, releaseQueuedMasterPost, routeHumanBusMessage, type WsDeps, type WsLike } from '../ws.js'

const dirs: string[] = []
afterEach(() => {
  for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true })
})

const primary = 'claude@mac:pilot-master'
const standby = 'claude@nas642:pilot-master'
const worker = 'codex@mac:pilot-worker'
const tick = () => new Promise(resolve => setTimeout(resolve, 0))

function pilot(options: { stateDir?: string; configured?: boolean; start?: number } = {}) {
  const dir = options.stateDir ?? mkdtempSync(join(tmpdir(), 'swarm-pr4-'))
  if (!options.stateDir) dirs.push(dir)
  let clock = options.start ?? 100
  const sent: Array<{ content: string; reply?: { messageReference: string }; nonce?: string }> = []
  const channel = {
    isTextBased: () => true,
    send: async (payload: (typeof sent)[number]) => {
      sent.push(payload)
      return { id: String(sent.length) }
    },
    messages: { fetch: async () => sent.map(entry => ({
      content: entry.content, author: { id: 'bot' }, reference: { messageId: entry.reply?.messageReference },
    })) },
  }
  const config = options.configured === false ? new SwarmConfig() : SwarmConfig.fromObject({
    swarms: { test1: { candidates: [{ alias: primary, priority: 1 }, { alias: standby, priority: 2 }] }, other: {} },
  })
  const coordinator = createSwarmCoordinator(dir, () => deps, () => clock)
  const deps: WsDeps = {
    now: () => clock,
    sessions: new SessionManager(),
    history: new ProjectHistory(dir),
    client: { isReady: () => true, user: { id: 'bot' }, channels: { fetch: async () => channel } } as unknown as WsDeps['client'],
    chatId: () => null,
    chunkLimit: 2000, chunkMode: 'length', replyToMode: 'first',
    inboxes: Inboxes.inStateDir(dir),
    claims: new Claims(),
    swarmConfig: config,
    swarmJournal: new SwarmJournal(),
    busChannelId: 'default-general',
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
  return { sent, post, connect, handlers, coordinator, deps, dir, time: (value: number) => { clock = value } }
}

test('test1 pilot queues independently, offers to its master, fences the old socket, then assigns exactly once', async () => {
  const p = pilot()
  const workerSocket = p.connect(worker)
  const other = p.connect('codex@mac:other-worker', 'other')
  const a = p.connect(primary, 'test1', 'master')
  const b = p.connect(standby, 'test1', 'master')
  expect(p.post('post-1')).toEqual([primary])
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
