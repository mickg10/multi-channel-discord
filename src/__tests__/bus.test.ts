import { describe, test, expect, beforeEach, mock } from 'bun:test'
import { createWsHandlers, HOLD_MS, parseChannelAssignments, resetBusRateLimit, routeHumanBusMessage } from '../ws.js'
import { CostClasses, HumanMail, Unread } from '../wake.js'
import { Subscriptions } from '../subscriptions.js'
import { ChannelDispatch } from '../channel-dispatch.js'
import { SwarmConfig } from '../swarm-config.js'
import { createHash } from 'node:crypto'
import { Inboxes, NodeRegistry } from '../nodes.js'
import type { WsData, WsDeps } from '../ws.js'
import { SessionManager, ProjectHistory } from '../sessions.js'
import { mkdtemp, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

interface MockWs { data: WsData; send: ReturnType<typeof mock> }
const makeWs = (): MockWs => ({ data: { sessionName: null, sendCallback: null }, send: mock((_m: string) => {}) })
const msgs = (ws: MockWs) => ws.send.mock.calls.map(c => JSON.parse(String(c[0])))

let sessions: SessionManager
let history: ProjectHistory
let posted: string[]
let unread: Unread

function deps(extra: Partial<WsDeps> = {}): WsDeps {
  const channel = { isTextBased: () => true, send: mock(async (p: any) => { posted.push(typeof p === 'string' ? p : p.content); return { id: 'mid' } }) }
  return {
    sessions, history,
    client: { channels: { fetch: mock(async () => channel) } } as any,
    chatId: () => 'dm1', chunkLimit: 2000, chunkMode: 'length', replyToMode: 'first',
    busChannelId: 'bus1', unread, ...extra,
  }
}

function register(h: ReturnType<typeof createWsHandlers>, name: string, secret?: string): MockWs {
  const ws = makeWs()
  h.message(ws as any, JSON.stringify({ type: 'register', name, projectPath: '/p/' + name, ...(secret && { secret }) }))
  return ws
}

beforeEach(async () => {
  sessions = new SessionManager()
  history = new ProjectHistory(await mkdtemp(join(tmpdir(), 'bus-test-')))
  posted = []
  unread = new Unread()
  resetBusRateLimit()
})

describe('router secret', () => {
  test('rejects register with wrong secret and blocks other calls', () => {
    const h = createWsHandlers(deps({ secret: 's3cret' }))
    const ws = register(h, 'claude@mac:src', 'nope')
    expect(ws.data.sessionName).toBeNull()
    expect(msgs(ws)[0].message).toContain('register rejected')
    h.message(ws as any, JSON.stringify({ type: 'busPost', text: 'hi' }))
    expect(msgs(ws)[1].message).toContain('Not authenticated')
  })
  test('accepts the right secret', () => {
    const h = createWsHandlers(deps({ secret: 's3cret' }))
    const ws = register(h, 'claude@mac:src', 's3cret')
    expect(ws.data.sessionName).toBe('claude@mac:src')
  })
})

describe('busPost', () => {
  test('untargeted busPost is mirrored and wakes nobody', async () => {
    const h = createWsHandlers(deps())
    const a = register(h, 'claude@mac:src')
    const b = register(h, 'codex@nas642:src')
    const c = register(h, 'agy@nas642:src')
    h.message(a as any, JSON.stringify({ type: 'busPost', text: 'hello all' }))
    await new Promise(r => setTimeout(r, 20))
    expect(msgs(b).some(x => x.type === 'message')).toBe(false)
    expect(msgs(c).some(x => x.type === 'message')).toBe(false)
    expect(unread.count('codex@nas642:src')).toBe(1)
    expect(unread.count('agy@nas642:src')).toBe(1)
    expect(unread.count('claude@mac:src')).toBe(0)
    expect(posted[0]).toContain('[claude@mac:src → all]')
  })

  test('targets one session by exact name and rejects a prefix', async () => {
    const h = createWsHandlers(deps())
    const a = register(h, 'claude@mac:src')
    const b = register(h, 'codex@nas642:src')
    const c = register(h, 'codex-photos@nas642:src')
    h.message(a as any, JSON.stringify({ type: 'busPost', text: 'x', to: 'codex-photos@nas642:src' }))
    await new Promise(r => setTimeout(r, 20))
    expect(msgs(c).some(x => x.type === 'message' && x.content === 'x')).toBe(true)
    expect(msgs(c).find(x => x.type === 'message').meta.message_id).toBe('mid')
    expect(msgs(b).some(x => x.type === 'message')).toBe(false)
    h.message(a as any, JSON.stringify({ type: 'busPost', text: 'y', to: 'codex' }))
    expect(msgs(a).at(-1).message).toContain('not an exact session name')
    expect(msgs(a).at(-1).message).toContain('codex@nas642:src')
    expect(msgs(b).some(x => x.content === 'y')).toBe(false)
    expect(msgs(c).some(x => x.content === 'y')).toBe(false)
  })

  test('errors on unknown target', () => {
    const h = createWsHandlers(deps())
    const a = register(h, 'claude@mac:src')
    h.message(a as any, JSON.stringify({ type: 'busPost', text: 'x', to: 'nobody' }))
    expect(msgs(a).at(-1).message).toContain('No session named "nobody"')
  })

  test('reply on the bus channel without a target wakes nobody', async () => {
    const h = createWsHandlers(deps())
    const a = register(h, 'claude@mac:src')
    const b = register(h, 'codex@nas642:src')
    h.message(a as any, JSON.stringify({ type: 'reply', text: 'via reply', chatId: 'bus1' }))
    await new Promise(r => setTimeout(r, 20))
    expect(msgs(b).some(x => x.type === 'message')).toBe(false)
    expect(unread.count('codex@nas642:src')).toBe(1)
    expect(posted.some(p => p.includes('via reply'))).toBe(true)
  })

  test('rate limit', () => {
    const h = createWsHandlers(deps({ busMaxPerMinute: 2 }))
    const a = register(h, 'claude@mac:rl')
    register(h, 'codex@nas642:rl')
    for (let i = 0; i < 3; i++) h.message(a as any, JSON.stringify({ type: 'busPost', text: 'x' + i }))
    expect(msgs(a).at(-1).message).toContain('rate limit')
  })

  test('listSessions returns names', () => {
    const h = createWsHandlers(deps())
    const a = register(h, 'claude@mac:src')
    register(h, 'agy@nas642:src')
    h.message(a as any, JSON.stringify({ type: 'listSessions', requestId: 'r1' }))
    const res = msgs(a).find(x => x.type === 'toolResult')
    expect(JSON.parse(res.data).map((s: any) => s.name)).toEqual(['claude@mac:src', 'agy@nas642:src'])
  })
})

describe('busPost home channels', () => {
  const origin = 'claude@mac:sender'
  const recipient = 'codex@mac:recipient'
  const subscriber = 'agy@mac:subscriber'

  function setup(raw?: string, opts: {
    fail?: 'fetch' | 'post'; swarm?: string; inboxes?: Inboxes
    homeLookupDelay?: number
    beforeSend?: (id: string, index: number) => Promise<void>
  } = {}) {
    const mirrors: string[] = []
    const chunks: { channel: string; content: string; nonce?: string }[] = []
    const fetched: string[] = []
    const subs = new Subscriptions()
    subs.add(subscriber, 'home')
    const d = deps({
      subs,
      inboxes: opts.inboxes,
      homeChannels: new Map(parseChannelAssignments(raw).map(([channel, name]) => [name, channel])),
      ...(opts.swarm && {
        swarmConfig: SwarmConfig.fromObject({ swarms: { [opts.swarm]: {} } }),
        swarmGeneralChannel: swarm => `${swarm}-general`,
      }),
      client: { channels: { fetch: async (id: string) => {
        fetched.push(id)
        if (id === 'home' && opts.homeLookupDelay) await Bun.sleep(opts.homeLookupDelay)
        if (id === 'home' && opts.fail === 'fetch') return null
        return {
          isTextBased: () => true,
          send: async ({ content, nonce }: { content: string; nonce?: string }) => {
            if (id === 'home' && opts.fail === 'post') throw new Error('fixture channel unavailable')
            await opts.beforeSend?.(id, chunks.length)
            mirrors.push(id)
            chunks.push({ channel: id, content, nonce })
            return { id: 'mid-' + id }
          },
        }
      } } } as unknown as WsDeps['client'],
    })
    const h = createWsHandlers(d)
    function connect(name: string) {
      const sock = makeWs()
      h.message(sock, JSON.stringify({ type: 'register', name, projectPath: '/p', instanceId: name, swarm: opts.swarm }))
      return sock
    }
    const sender = connect(origin)
    const target = connect(recipient)
    const other = connect(subscriber)
    async function post(to: string | undefined, requestId = 'post', text = 'review the release notes', publishId = requestId) {
      h.message(sender, JSON.stringify({ type: 'busPost', text, to, requestId, publish_id: publishId }))
      const deadline = Date.now() + 3500
      while (!msgs(sender).some(frame => frame.requestId === requestId)) {
        if (Date.now() > deadline) throw new Error('bus home fixture did not receive a result')
        await Bun.sleep(1)
      }
      return msgs(sender).find(frame => frame.requestId === requestId)
    }
    return { sender, target, other, post, mirrors, chunks, fetched, h }
  }

  test('mapped sender mirrors to home and preserves the directed recipient and message reference', async () => {
    const f = setup(`home=${origin}`, { inboxes: new Inboxes() })
    expect(JSON.parse((await f.post(recipient)).data).committed).toEqual([recipient])
    expect(f.mirrors).toEqual(['home'])
    expect(msgs(f.target).find(frame => frame.type === 'message').meta).toMatchObject({ chat_id: 'home', message_id: 'mid-home' })
    expect(msgs(f.other).some(frame => frame.type === 'message')).toBe(false)
  })

  const longBody = 'A'.repeat(1900) + 'B'.repeat(1900) + 'C'.repeat(1900)

  for (const delay of [400, 750]) {
    test(`all three home chunks with ${delay} ms send latency keep their destination and first reference`, async () => {
      const f = setup(`home=${origin}`, { inboxes: new Inboxes(), beforeSend: () => Bun.sleep(delay) })
      const receipt = JSON.parse((await f.post(recipient, 'long', longBody)).data)
      expect(receipt).toEqual({ publish_id: 'long', committed: [recipient] })
      expect(f.mirrors).toEqual(['home', 'home', 'home'])
      expect(f.chunks.map(value => value.content).join('')).toBe(`**[${origin} → ${recipient}]** ${longBody}`)
      expect(msgs(f.target).find(frame => frame.type === 'message')?.meta).toMatchObject({ chat_id: 'home', message_id: 'mid-home' })
    })
  }

  test('a timed-out home lookup falls back without a late home send', async () => {
    const f = setup(`home=${origin}`, { homeLookupDelay: 900, inboxes: new Inboxes() })
    expect(JSON.parse((await f.post(recipient)).data).committed).toEqual([recipient])
    await Bun.sleep(180)
    expect(f.fetched).toEqual(['home', 'bus1'])
    expect(f.mirrors).toEqual(['bus1'])
  })

  test('an in-flight first home send cannot trigger a duplicate in general', async () => {
    const inboxes = new Inboxes()
    let finishFirstSend!: () => void
    const firstSend = new Promise<void>(resolve => { finishFirstSend = resolve })
    const first = setup(`home=${origin}`, { inboxes, beforeSend: () => firstSend })
    expect(JSON.parse((await first.post(recipient)).data).mirror).toBe('failed')
    expect(first.fetched).toEqual(['home'])

    sessions = new SessionManager()
    const retry = setup(`home=${origin}`, { inboxes, fail: 'fetch' })
    expect(JSON.parse((await retry.post(recipient, 'retry', undefined, 'post')).data).mirror).toBe('failed')
    finishFirstSend()
    await Bun.sleep(0)
    expect(first.mirrors).toEqual(['home'])
    expect(retry.fetched).toEqual(['home'])
    expect(retry.mirrors).toEqual([])
  })

  test('a partially accepted home mirror retries only in home across router restarts', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'partial-home-mirror-'))
    const first = setup(`home=${origin}`, {
      inboxes: Inboxes.inStateDir(dir),
      beforeSend: async (channel, index) => {
        if (channel === 'home' && index === 1) throw new Error('fixture chunk unavailable')
      },
    })
    const receipt = { publish_id: 'partial', committed: [recipient] }
    expect(JSON.parse((await first.post(recipient, 'partial', longBody)).data)).toEqual({ ...receipt, mirror: 'failed' })
    expect(first.mirrors).toEqual(['home'])

    sessions = new SessionManager()
    const unavailable = setup(`home=${origin}`, { fail: 'fetch', inboxes: Inboxes.inStateDir(dir) })
    expect(JSON.parse((await unavailable.post(recipient, 'retry-fail', longBody, 'partial')).data)).toEqual({
      ...receipt, mirror: 'failed',
    })
    expect(unavailable.fetched).toEqual(['home'])
    expect(unavailable.mirrors).toEqual([])

    sessions = new SessionManager()
    const retry = setup(`home=${origin}`, { inboxes: Inboxes.inStateDir(dir) })
    expect(JSON.parse((await retry.post(recipient, 'retry-ok', longBody, 'partial')).data)).toEqual(receipt)
    expect(retry.mirrors).toEqual(['home', 'home', 'home'])
    expect(retry.chunks[0]?.nonce).toBe(first.chunks[0]?.nonce)
    expect(msgs(retry.target).some(frame => frame.type === 'message')).toBe(false)
  })

  test('an unmapped sender uses general and explicit replies stay in general', async () => {
    const legacy = setup()
    await legacy.post(recipient)
    expect(legacy.mirrors).toEqual(['bus1'])

    sessions = new SessionManager()
    const mapped = setup(`home=${origin}`)
    mapped.h.message(mapped.sender, JSON.stringify({ type: 'reply', text: 'explicit', chatId: 'bus1', requestId: 'reply' }))
    await Bun.sleep(10)
    expect(mapped.mirrors).toEqual(['bus1'])
  })

  test('exact wins over globs and the longest matching glob wins', async () => {
    const exact = setup(`long=claude@mac:send*,home=${origin},short=claude@mac:*`)
    await exact.post(recipient)
    expect(exact.mirrors).toEqual(['home'])
    sessions = new SessionManager()
    const glob = setup('long=claude@mac:send*,short=claude@mac:*')
    await glob.post(recipient)
    expect(glob.mirrors).toEqual(['long'])
    expect(parseChannelAssignments('home=one, home=two*')).toEqual([['home', 'one'], ['home', 'two*']])
  })

  test('unmapped non-default sender keeps its swarm general', async () => {
    const f = setup(undefined, { swarm: 'pilot' })
    await f.post(recipient)
    expect(f.mirrors).toEqual(['pilot-general'])
  })

  for (const fail of ['fetch', 'post'] as const) {
    test(`failed home ${fail} falls back to general with one delivery`, async () => {
      const f = setup(`home=${origin}`, { fail, inboxes: new Inboxes() })
      expect(JSON.parse((await f.post(recipient)).data).committed).toEqual([recipient])
      expect(f.fetched).toEqual(['home', 'bus1'])
      expect(f.mirrors).toEqual(['bus1'])
      const delivered = msgs(f.target).filter(frame => frame.type === 'message')
      expect(delivered).toHaveLength(1)
      expect(delivered[0].meta).toMatchObject({ chat_id: 'bus1', message_id: 'mid-bus1' })
    })
  }

  test('home preserves passive and all wake audiences from general', async () => {
    const baseline = setup()
    const baselineAll = JSON.parse((await baseline.post('all')).data).committed
    const baselinePassive = JSON.parse((await baseline.post(undefined, 'passive')).data).committed
    sessions = new SessionManager()
    const mapped = setup(`home=${origin}`)
    expect(JSON.parse((await mapped.post('all')).data).committed).toEqual(baselineAll)
    expect(JSON.parse((await mapped.post(undefined, 'passive')).data).committed).toEqual(baselinePassive)
    expect(baselineAll.toSorted()).toEqual([subscriber, recipient])
    expect(baselinePassive).toEqual([])
    expect(mapped.mirrors).toEqual(['home', 'home'])
    expect(msgs(mapped.target).filter(frame => frame.type === 'message')).toHaveLength(1)
    expect(msgs(mapped.other).filter(frame => frame.type === 'message')).toHaveLength(1)
  })
})

describe('human bus messages', () => {
  test('exact @name targets one session; untargeted human mail wakes only the dispatcher', () => {
    const d = deps({ dispatcher: 'codex@nas642:src' })
    const h = createWsHandlers(d)
    const a = register(h, 'claude@mac:src')
    const b = register(h, 'codex@nas642:src')
    const c = register(h, 'agy@nas642:src')
    expect(routeHumanBusMessage('@codex@nas642:src do the thing', { user: 'me', from_human: 'true' }, sessions, undefined, d)).toEqual(['codex@nas642:src'])
    expect(msgs(b).find(x => x.type === 'message').content).toBe('do the thing')
    expect(msgs(b).find(x => x.type === 'message').meta.from_human).toBe('true')
    expect(msgs(a).some(x => x.type === 'message')).toBe(false)
    expect(routeHumanBusMessage('yes', { user: 'me', from_human: 'true', message_id: 'q9' }, sessions, undefined, d)).toEqual(['codex@nas642:src'])
    expect(msgs(c).some(x => x.type === 'message')).toBe(false)
    expect(routeHumanBusMessage('@codex which one', { user: 'me', from_human: 'true' }, sessions, undefined, d)).toEqual([])
    expect(msgs(b).filter(x => x.content === 'which one')).toHaveLength(0)
    expect(msgs(c).some(x => x.type === 'message')).toBe(false)
    expect(routeHumanBusMessage('11: no', { user: 'me', from_human: 'true', message_id: 'q11' }, sessions, undefined, d)).toEqual(['codex@nas642:src'])
    const eleven = msgs(b).find(x => x.content === '11: no')
    expect(eleven.meta.from_human).toBe('true')
    expect(msgs(a).some(x => x.content === '11: no')).toBe(false)
    expect(msgs(c).some(x => x.content === '11: no')).toBe(false)
    const errors: string[] = []
    const worded = deps({ dispatcher: 'codex@nas642:src', onRoutingError: (m) => errors.push(m) })
    expect(routeHumanBusMessage('claude look at the latch', { user: 'me', from_human: 'true' }, sessions, undefined, worded)).toEqual(['codex@nas642:src'])
    expect(msgs(a).some(x => x.content === 'claude look at the latch')).toBe(false)
    expect(routeHumanBusMessage('codex: restart yourself', { user: 'me', from_human: 'true' }, sessions, undefined, worded)).toEqual([])
    expect(errors.at(-1)).toContain('not an exact session name')
    expect(msgs(b).some(x => x.content === 'restart yourself')).toBe(false)
  })

  test('with no dispatcher, a human post wakes live push sessions and skips headless agents', () => {
    const nodes = new NodeRegistry()
    const notes: string[] = []
    const d = deps({ nodes, onRouteNote: (m) => notes.push(m) })
    const h = createWsHandlers(d)
    const push = register(h, 'claude@mac:src')
    const pull = makeWs()
    h.message(pull as any, JSON.stringify({ type: 'register', name: 'pull@mac:src', projectPath: '/p', mode: 'pull' }))
    const nodeWs = makeWs()
    h.message(nodeWs as any, JSON.stringify({ type: 'registerNode', node: 'nas', agents: [{ name: 'headless@nas:src', kind: 'codex' }] }))
    const woken = routeHumanBusMessage('status?', { user: 'mick', from_human: 'true', message_id: 'q' }, sessions, undefined, d)
    expect(woken).toEqual(['claude@mac:src'])
    const got = msgs(push).find(x => x.type === 'message')
    expect(got.content).toBe('status?')
    expect(got.meta.from_human).toBe('true')
    expect(got.meta.routed).toBe('interactive')
    expect(msgs(pull).some(x => x.type === 'message')).toBe(false)
    expect(msgs(nodeWs).some(x => x.type === 'wake')).toBe(false)
    expect(notes.at(-1)).toContain('routed to claude@mac:src')
    expect(notes.at(-1)).toContain('no dispatcher')

    const onlyHeadless = new NodeRegistry()
    const quiet: string[] = []
    const d2 = deps({ nodes: onlyHeadless, onRouteNote: (m) => quiet.push(m) })
    const h2 = createWsHandlers(d2)
    const node2 = makeWs()
    h2.message(node2 as any, JSON.stringify({ type: 'registerNode', node: 'nas', agents: [{ name: 'headless@nas:src', kind: 'codex' }] }))
    sessions.deregisterSession('claude@mac:src')
    sessions.deregisterSession('pull@mac:src')
    expect(routeHumanBusMessage('status?', { user: 'mick', from_human: 'true' }, sessions, undefined, d2)).toEqual([])
    expect(msgs(node2).some(x => x.type === 'wake')).toBe(false)
    expect(quiet[0]).toContain('not routed')
    expect(quiet[0]).toContain('Headless')

    const none: string[] = []
    const d3 = deps({ onRouteNote: (m) => none.push(m) })
    expect(routeHumanBusMessage('hello', { user: 'mick', from_human: 'true' }, new SessionManager(), undefined, d3)).toEqual([])
    expect(none[0]).toContain('no agent sessions are connected')
  })

  test('a Discord reply that names a session wakes that session, not the dispatcher', () => {
    const d = deps({ dispatcher: 'codex@nas642:src' })
    const h = createWsHandlers(d)
    register(h, 'codex@nas642:src')
    const agy = register(h, 'agy@nas642:src')
    const woken = routeHumanBusMessage('@agy@nas642:src do this', { user: 'mick', from_human: 'true', unbound_reply: 'hm1', message_id: 'r1' }, sessions, undefined, d)
    expect(woken).toEqual(['agy@nas642:src'])
    const got = msgs(agy).find(x => x.type === 'message')
    expect(got.content).toBe('do this')
    expect(got.meta.from_human).toBe('true')
    expect(got.meta.question_id).toBe('hm1')
  })

  test('an incomplete @all token does not fan out', () => {
    const errors: string[] = []
    const d = deps({ onRoutingError: (m) => errors.push(m) })
    const h = createWsHandlers(d)
    const a = register(h, 'claude@mac:src')
    const b = register(h, 'codex@nas642:src')
    expect(routeHumanBusMessage('@all-team@mac:src do this', { user: 'mick', from_human: 'true' }, sessions, undefined, d)).toEqual([])
    expect(routeHumanBusMessage('@all:synthesiz compare', { user: 'mick', from_human: 'true' }, sessions, undefined, d)).toEqual([])
    expect(msgs(a).some(x => x.type === 'message')).toBe(false)
    expect(msgs(b).some(x => x.type === 'message')).toBe(false)
    expect(errors).toHaveLength(2)
  })

  test('dispatch re-delivers the original human message and only the dispatcher may call it', async () => {
    const humanMail = new HumanMail()
    const d = deps({ dispatcher: 'codex@nas642:src', humanMail })
    const h = createWsHandlers(d)
    const claude = register(h, 'claude@mac:src')
    const dispatcher = register(h, 'codex@nas642:src')
    const agy = register(h, 'agy@nas642:src')
    routeHumanBusMessage('fix the router', { user: 'mick', from: 'mick', from_human: 'true', message_id: 'm1', chat_id: 'bus1' }, sessions, undefined, d)
    expect(msgs(dispatcher).find(x => x.type === 'message').content).toBe('fix the router')
    expect(msgs(agy).some(x => x.type === 'message')).toBe(false)

    h.message(claude as any, JSON.stringify({ type: 'dispatch', requestId: 'no', messageId: 'm1', to: ['agy@nas642:src'] }))
    expect(msgs(claude).at(-1).success).toBe(false)
    expect(msgs(agy).some(x => x.type === 'message')).toBe(false)

    h.message(dispatcher as any, JSON.stringify({ type: 'dispatch', requestId: 'bad', messageId: 'm1', to: ['agy'] }))
    expect(msgs(dispatcher).at(-1).success).toBe(false)
    expect(String(msgs(dispatcher).at(-1).data)).toContain('not an exact session name')
    expect(msgs(agy).some(x => x.type === 'message')).toBe(false)

    h.message(dispatcher as any, JSON.stringify({ type: 'dispatch', requestId: 'ok', messageId: 'm1', to: ['agy@nas642:src'] }))
    const res = msgs(dispatcher).find(x => x.requestId === 'ok')
    expect(res.success).toBe(true)
    const got = msgs(agy).find(x => x.type === 'message')
    expect(got.content).toBe('fix the router')
    expect(got.meta.from_human).toBe('true')
    expect(got.meta.question_id).toBe('m1')
    expect(got.meta.from).toBe('mick')
    expect(got.meta.routed).toBe('dispatch')
    expect(msgs(claude).some(x => x.content === 'fix the router')).toBe(false)
    await new Promise(r => setTimeout(r, 20))
    expect(posted.some(p => p.includes('routed to agy@nas642:src'))).toBe(true)
  })

  test('per-channel dispatch is scoped, durable, and falls back for an offline dispatcher', async () => {
    const seat = 'agy@nas642:coordinator'
    const worker = 'codex@nas642:worker'
    const admin = 'claude@mac:swarm-master'
    const global = 'claude@mac:global'
    const bindings = new Map([['topic', seat], ['other', worker]])
    const admins = new Set([admin])
    const dir = await mkdtemp(join(tmpdir(), 'channel-dispatch-'))
    const channelDispatch = ChannelDispatch.inStateDir(dir, bindings, admins)
    const logs: string[] = []
    const d = deps({
      channelDispatch, dispatcher: global, humanMail: new HumanMail(),
      lifecycleLog: line => logs.push(line),
    })
    const h = createWsHandlers(d)
    let coordinator = register(h, seat)
    const regular = register(h, worker)
    const administrator = register(h, admin)
    const globalDispatcher = register(h, global)
    const tool = (ws: MockWs, frame: Record<string, unknown>) => {
      h.message(ws as any, JSON.stringify({ requestId: 'operation', ...frame }))
      return msgs(ws).at(-1)
    }
    const toggle = (ws: MockWs, channel: string, mode: string) =>
      tool(ws, { type: 'channelDispatch', channel, mode })
    const dispatch = (ws: MockWs, messageId: string) =>
      tool(ws, { type: 'dispatch', messageId, to: [worker] })
    const post = (id: string, channel: string, body = id) =>
      routeHumanBusMessage(body, { message_id: id, chat_id: channel, from_human: 'true' },
        sessions, [seat, worker], d)

    expect(toggle(regular, 'topic', 'off').data).toBe('channel_dispatch_forbidden')
    expect(toggle(coordinator, 'other', 'off').data).toBe('channel_dispatch_forbidden')
    expect(toggle(administrator, 'unknown', 'off').data).toBe('channel_dispatch_forbidden')
    expect(toggle(coordinator, 'topic', 'bad').success).toBe(false)
    expect(post('directed', 'topic', `@${worker} addressed`)).toEqual([worker])
    expect(dispatch(coordinator, 'directed').success).toBe(false)
    expect(post('untargeted', 'topic')).toEqual([seat])
    expect(dispatch(globalDispatcher, 'untargeted').success).toBe(false)
    expect(dispatch(coordinator, 'untargeted').success).toBe(true)
    expect(msgs(regular).find(frame => frame.content === 'untargeted')?.meta).toMatchObject({
      question_id: 'untargeted', from_human: 'true', routed: 'dispatch',
    })
    expect(post('other-message', 'other')).toEqual([worker])
    expect(dispatch(coordinator, 'other-message').success).toBe(false)
    expect(post('legacy', 'unconfigured')).toEqual([global])

    expect(toggle(coordinator, 'topic', 'off').success).toBe(true)
    expect(post('off', 'topic').sort()).toEqual([seat, worker].sort())
    expect(dispatch(coordinator, 'off').success).toBe(false)
    expect(ChannelDispatch.inStateDir(dir, bindings, admins).mode('topic')).toBe('off')
    expect(toggle(administrator, 'topic', 'on').success).toBe(true)
    expect(ChannelDispatch.inStateDir(dir, bindings, admins).mode('topic')).toBe('on')

    h.close(coordinator as any)
    expect(post('offline', 'topic')).toEqual([])
    expect(msgs(regular).some(frame => frame.content === 'offline')).toBe(false)
    expect(channelDispatch.mode('topic')).toBe('on')
    coordinator = register(h, seat)
    expect(msgs(coordinator).find(frame => frame.content === 'offline')?.meta).toMatchObject({ routed: 'dispatcher' })
    expect(post('back', 'topic')).toEqual([seat])
    expect(dispatch(coordinator, 'offline').success).toBe(true)
    expect(logs.map(line => JSON.parse(line)).filter(log => log.event === 'channel_dispatch')).toEqual([
      expect.objectContaining({ name: seat, reason: 'channel=topic mode=off' }),
      expect.objectContaining({ name: admin, reason: 'channel=topic mode=on' }),
    ])
  })

  test('a topic post that opens with a seat name skips the channel dispatcher', () => {
    const seat = 'opencode@nas642:catalyst-router'
    const neon = 'agy@nas642:catalyst-neon'
    const astra = 'codex-photos@nas642:catalyst-astra'
    const d = deps({ channelDispatch: new ChannelDispatch(new Map([['topic', seat]])), humanMail: new HumanMail() })
    const h = createWsHandlers(d)
    register(h, seat)
    const neonWs = register(h, neon)
    register(h, astra)
    const post = (id: string, body: string) =>
      routeHumanBusMessage(body, { message_id: id, chat_id: 'topic', from_human: 'true' }, sessions, [seat, neon, astra], d)
    expect(post('n1', 'Neon - even a 100ms solve')).toEqual([neon])
    expect(msgs(neonWs).find(x => x.content === 'Neon - even a 100ms solve')?.meta).toMatchObject({ to: neon, routed: 'seat-name' })
    expect(post('n2', 'Astra, what next')).toEqual([astra])
    expect(post('n3', 'what next for everyone')).toEqual([seat])
  })

  test('a post for a reconnecting seat or dispatcher waits for it instead of fanning out', async () => {
    const seat = 'opencode@nas642:catalyst-router'
    const neon = 'agy@nas642:catalyst-neon'
    const grok = 'grok@nas642:catalyst-grok'
    const d = deps({ channelDispatch: new ChannelDispatch(new Map([['topic', seat]])), humanMail: new HumanMail() })
    const h = createWsHandlers(d)
    const r = register(h, seat)
    const n = register(h, neon)
    const g = register(h, grok)
    h.close(r as any); h.close(n as any)
    const post = (id: string, body: string) =>
      routeHumanBusMessage(body, { message_id: id, chat_id: 'topic', from_human: 'true' }, sessions, [seat, neon, grok], d)
    expect(post('named', 'Neon - ask carbon')).toEqual([])
    expect(post('plain', 'what next')).toEqual([])
    expect(msgs(g).some(x => x.type === 'message')).toBe(false)
    const neon2 = register(h, neon)
    expect(msgs(neon2).find(x => x.content === 'Neon - ask carbon')?.meta).toMatchObject({ to: neon, routed: 'seat-name' })
    const seat2 = register(h, seat)
    expect(msgs(seat2).find(x => x.content === 'what next')?.meta).toMatchObject({ to: seat, routed: 'dispatcher' })
    expect(msgs(g).some(x => x.type === 'message')).toBe(false)
  })

  test('a held post routes normally once the hold expires', async () => {
    const seat = 'opencode@nas642:catalyst-router'
    const grok = 'grok@nas642:catalyst-grok'
    const d = deps({ channelDispatch: new ChannelDispatch(new Map([['topic', seat]])), humanMail: new HumanMail() })
    const h = createWsHandlers(d)
    const r = register(h, seat)
    const g = register(h, grok)
    h.close(r as any)
    const realSetTimeout = globalThis.setTimeout
    let fire: (() => void) | undefined
    globalThis.setTimeout = ((fn: () => void, ms: number) => { if (ms === HOLD_MS) { fire = fn; return { unref() {} } } return realSetTimeout(fn, ms) }) as any
    try {
      expect(routeHumanBusMessage('what next', { message_id: 'late', chat_id: 'topic', from_human: 'true' }, sessions, [seat, grok], d)).toEqual([])
    } finally { globalThis.setTimeout = realSetTimeout }
    fire!()
    expect(msgs(g).find(x => x.content === 'what next')?.meta).toMatchObject({ routed: 'interactive' })
  })

  test('a channel default seat gets untargeted posts when the dispatcher is offline', () => {
    const router = 'opencode@nas642:catalyst-router'
    const neonTt = 'agy@nas642:catalyst-neon-tt'
    const neon = 'agy@nas642:catalyst-neon'
    const d = deps({
      channelDispatch: new ChannelDispatch(new Map([['topic', router]])),
      channelDefaults: new Map([['topic', neonTt]]), humanMail: new HumanMail(),
    })
    const h = createWsHandlers(d)
    const r = register(h, router)
    const t = register(h, neonTt)
    register(h, neon)
    const post = (id: string, body: string) =>
      routeHumanBusMessage(body, { message_id: id, chat_id: 'topic', from_human: 'true' }, sessions, [router, neonTt, neon], d)
    expect(post('d', 'Status?')).toEqual([router])
    h.close(r as any)
    expect(post('s', 'Status?')).toEqual([neonTt])
    expect(msgs(t).find(x => x.content === 'Status?')?.meta).toMatchObject({ routed: 'channel-default' })
    expect(post('n', 'Neon - ask carbon')).toEqual([neon])
    expect(post('o', 'Status?')).toEqual([neonTt])
    routeHumanBusMessage('elsewhere', { message_id: 'e', chat_id: 'other', from_human: 'true' }, sessions, [router, neonTt], d)
    expect(msgs(t).find(x => x.content === 'elsewhere')?.meta.routed).not.toBe('channel-default')
  })

  test('dispatch exclusions reject mixed target lists while exact posts still deliver', async () => {
    const coordinator = 'agy@mac:coordinator'
    const excluded = 'claude@nas642:src'
    const eligible = 'codex@mac:recipient'
    const d = deps({
      channelDispatch: new ChannelDispatch(new Map([['topic', coordinator]])),
      dispatchExclude: new Set([excluded]), humanMail: new HumanMail(),
    })
    const h = createWsHandlers(d)
    const owner = register(h, coordinator)
    const restricted = register(h, excluded)
    const recipient = register(h, eligible)
    const meta = { chat_id: 'topic', message_id: 'human', from_human: 'true' }
    expect(routeHumanBusMessage('Please review.', meta, sessions, undefined, d)).toEqual([coordinator])
    h.message(owner, JSON.stringify({ type: 'dispatch', requestId: 'dispatch', messageId: 'human', to: [eligible, excluded] }))
    expect(msgs(owner).at(-1)).toMatchObject({
      success: false, data: `dispatch_excluded: ${excluded} is reachable by name only`,
    })
    expect(msgs(restricted).some(frame => frame.type === 'message')).toBe(false)
    expect(msgs(recipient).some(frame => frame.type === 'message')).toBe(false)
    h.message(recipient, JSON.stringify({ type: 'busPost', to: excluded, text: 'Direct agent post' }))
    await Bun.sleep(20)
    expect(msgs(restricted).some(frame => frame.content === 'Direct agent post')).toBe(true)
    expect(routeHumanBusMessage(`@${excluded} Direct human post`, meta, sessions, undefined, d)).toEqual([excluded])
    expect(msgs(restricted).some(frame => frame.content === 'Direct human post')).toBe(true)
  })

  test('the current channel dispatcher can finish a previous seat’s routed post after restart', async () => {
    const former = 'codex@mac:former'
    const current = 'opencode@mac:current'
    const worker = 'agy@mac:worker'
    const dir = await mkdtemp(join(tmpdir(), 'channel-dispatch-handoff-'))
    const path = join(dir, 'channel-dispatch-mail.json')
    const before = deps({
      channelDispatch: new ChannelDispatch(new Map([['topic', former], ['other', former]])),
      humanMail: new HumanMail(path),
    })
    const initial = createWsHandlers(before)
    register(initial, former)
    register(initial, worker)
    const post = (id: string, channel: string, body: string) =>
      routeHumanBusMessage(body, { message_id: id, chat_id: channel, from_human: 'true', from: 'human' },
        sessions, [former, worker], before)
    expect(post('pending', 'topic', 'original text')).toEqual([former])
    expect(post('foreign', 'other', 'other channel')).toEqual([former])
    expect(post('direct', 'topic', `@${worker} directly addressed`)).toEqual([worker])

    sessions = new SessionManager()
    const after = deps({
      channelDispatch: new ChannelDispatch(new Map([['topic', current], ['other', former]])),
      humanMail: new HumanMail(path),
    })
    const h = createWsHandlers(after)
    const oldSeat = register(h, former)
    const newSeat = register(h, current)
    const recipient = register(h, worker)
    const dispatch = (ws: MockWs, id: string) => {
      h.message(ws, JSON.stringify({ type: 'dispatch', requestId: id, messageId: id, to: [worker] }))
      return msgs(ws).at(-1)?.success
    }
    expect(dispatch(oldSeat, 'pending')).toBe(false)
    expect(dispatch(newSeat, 'foreign')).toBe(false)
    expect(dispatch(newSeat, 'direct')).toBe(false)
    expect(dispatch(newSeat, 'pending')).toBe(true)
    const delivered = msgs(recipient).filter(frame => frame.content === 'original text')
    expect(delivered).toHaveLength(1)
    expect(delivered[0].meta).toMatchObject({
      chat_id: 'topic', message_id: 'pending', question_id: 'pending', from_human: 'true', from: 'human',
    })
  })

  test('when the dispatcher is offline, the channel owner gets the original human message', () => {
    const d = deps({ dispatcher: 'offline@nowhere', channelOwners: new Map([['bus1', 'agy@nas642:src']]) })
    const h = createWsHandlers(d)
    register(h, 'claude@mac:src')
    const owner = register(h, 'agy@nas642:src')
    const woken = routeHumanBusMessage('yes', { user: 'mick', from_human: 'true', chat_id: 'bus1', message_id: 'q1' }, sessions, undefined, d)
    expect(woken).toEqual(['agy@nas642:src'])
    const got = msgs(owner).find(x => x.type === 'message')
    expect(got.content).toBe('yes')
    expect(got.meta.from_human).toBe('true')
    expect(got.meta.message_id).toBe('q1')
  })
})

describe('to human', () => {
  test('posts to channel without fan-out', async () => {
    const h = createWsHandlers(deps())
    const a = register(h, 'claude@mac:src')
    const b = register(h, 'codex@nas642:src')
    h.message(a as any, JSON.stringify({ type: 'busPost', text: 'status: done', to: 'human' }))
    await new Promise(r => setTimeout(r, 10))
    expect(msgs(b).some(x => x.type === 'message')).toBe(false)
    expect(posted[0]).toContain('[claude@mac:src → human]')
  })
})

describe('channels', () => {
  const { Subscriptions } = require('../subscriptions.js')
  function chDeps(subs: any) {
    const chans = [{ id: 'bus1', name: 'general' }, { id: 'c2', name: 'photos-debug', topic: 't' }]
    return deps({
      subs,
      channelOps: {
        resolve: async (r: string) => chans.find(c => c.id === r || c.name === r.replace(/^#/, '')) ?? null,
        list: async () => chans,
        create: async (name: string) => { const c = { id: 'c3', name }; chans.push(c); return c },
      },
    })
  }
  const tick = () => new Promise(r => setTimeout(r, 10))

  test('channel_post is mirrored to subscribers and does not wake them', async () => {
    const subs = new Subscriptions()
    const h = createWsHandlers(chDeps(subs))
    const a = register(h, 'claude@mac:src'), b = register(h, 'codex@nas642'), c = register(h, 'agy@mac:src')
    subs.add('codex@nas642', 'c2')
    h.message(a as any, JSON.stringify({ type: 'channelPost', channel: '#photos-debug', text: 'hi' }))
    await tick()
    expect(msgs(b).some(x => x.type === 'message')).toBe(false)
    expect(msgs(c).some(x => x.type === 'message')).toBe(false)
    expect(unread.count('codex@nas642')).toBe(1)
    expect(unread.count('agy@mac:src')).toBe(0)
    expect(posted[0]).toContain('[claude@mac:src → subscribers]')
    expect(posted[0]).toContain('hi')
  })

  test('subscribe / list / unsubscribe / create', async () => {
    const subs = new Subscriptions()
    const h = createWsHandlers(chDeps(subs))
    const a = register(h, 'claude@mac:src')
    const res = (id: string) => msgs(a).find(x => x.type === 'toolResult' && x.requestId === id)
    h.message(a as any, JSON.stringify({ type: 'channelSubscribe', requestId: 's1', channel: 'photos-debug' }))
    await tick()
    expect(subs.has('claude@mac:src', 'c2')).toBe(true)
    h.message(a as any, JSON.stringify({ type: 'channelList', requestId: 'l1' }))
    await tick()
    const list = JSON.parse(res('l1').data)
    expect(list.find((c: any) => c.id === 'c2').subscribed).toBe(true)
    expect(list.find((c: any) => c.id === 'bus1').default).toBe(true)
    h.message(a as any, JSON.stringify({ type: 'channelUnsubscribe', requestId: 'u1', channel: 'c2' }))
    await tick()
    expect(subs.has('claude@mac:src', 'c2')).toBe(false)
    h.message(a as any, JSON.stringify({ type: 'channelCreate', requestId: 'k1', name: 'new-task', topic: 'x' }))
    await tick()
    expect(JSON.parse(res('k1').data).created).toBe(true)
    expect(subs.has('claude@mac:src', 'c3')).toBe(true)
  })

  test('untargeted human message wakes the dispatcher, not every subscriber', () => {
    const d = deps({ dispatcher: 'codex@nas642' })
    const h = createWsHandlers(d)
    register(h, 'claude@mac:src'); const b = register(h, 'codex@nas642'); const c = register(h, 'agy@mac:src')
    const out = routeHumanBusMessage('status?', { user: 'me', from_human: 'true', chat_id: 'c2' }, sessions, ['codex@nas642', 'agy@mac:src'], d)
    expect(out).toEqual(['codex@nas642'])
    const got = msgs(b).find(x => x.type === 'message')
    expect(got.content).toBe('status?')
    expect(got.meta.from_human).toBe('true')
    expect(got.meta.routed).toBe('dispatcher')
    expect(msgs(c).some(x => x.type === 'message')).toBe(false)
  })

  test('@all is explicit, cheap first, and synthesis does not paste earlier replies', () => {
    const costs = new CostClasses()
    costs.set('cheap@x', 'cheap')
    costs.set('premium@x', 'premium')
    const d = deps({ costs, staggerMs: 40 })
    const h = createWsHandlers(d)
    register(h, 'claude@mac:src')
    const cheap = register(h, 'cheap@x')
    const premium = register(h, 'premium@x')
    const woken = routeHumanBusMessage('@all compare', { user: 'me', from_human: 'true' }, sessions, undefined, d)
    expect(woken[0]).toBe('cheap@x')
    expect(woken).toEqual(['cheap@x', 'claude@mac:src', 'premium@x'])
    expect(msgs(cheap).find(x => x.type === 'message').content).toBe('compare')
    expect(msgs(premium).some(x => x.type === 'message')).toBe(false)
    const synth = routeHumanBusMessage('@all:synthesis compare', { user: 'me', from_human: 'true' }, sessions, undefined, d)
    expect(synth[0]).toBe('cheap@x')
    expect(msgs(cheap).filter(x => x.type === 'message').at(-1).content).toContain('synthesis: read this channel')
    expect(msgs(cheap).filter(x => x.type === 'message').at(-1).content).not.toContain('[claude')
  })

  test('legacy subscriptions follow a rename and a same-instance reclaim across router restart', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'subs-reclaim-'))
    const subs = Subscriptions.inStateDir(dir)
    const d = chDeps(subs)
    const h = createWsHandlers(d)
    const ws = makeWs()
    const instanceId = 'same-instance'
    h.message(ws, JSON.stringify({ type: 'register', name: 'claude@mac:bbq-2', projectPath: '/p', instanceId }))
    h.message(ws, JSON.stringify({ type: 'channelSubscribe', requestId: 's', channel: 'photos-debug' }))
    await tick()
    expect(subs.subscribers('c2')).toEqual(['claude@mac:bbq-2'])
    h.message(ws, JSON.stringify({ type: 'rename', name: 'claude@mac:bbq-tmp' }))
    expect(subs.subscribers('c2')).toEqual(['claude@mac:bbq-tmp'])
    h.close(ws)

    const restarted = Subscriptions.inStateDir(dir)
    const next = createWsHandlers({ ...d, sessions: new SessionManager(), subs: restarted })
    const reconnect = makeWs()
    next.message(reconnect, JSON.stringify({ type: 'register', name: 'claude@mac:bbq', projectPath: '/p', instanceId }))
    expect(restarted.subscribers('c2')).toEqual(['claude@mac:bbq'])
    expect(Subscriptions.inStateDir(dir).subscribers('c2')).toEqual(['claude@mac:bbq'])
  })

  test('old alias-keyed files migrate existing native bindings and preserve legacy names', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'subs-migration-'))
    await writeFile(join(dir, 'subscriptions.json'), JSON.stringify({ 'old-native': ['c2'], legacy: ['c2'] }))
    const subs = Subscriptions.inStateDir(dir)
    subs.upgradeNativeAliases([['old-native', 'native-identity']])
    const restarted = Subscriptions.inStateDir(dir)
    expect(restarted.subscribers('c2')).toEqual(['legacy'])
    expect(restarted.nativeSubscribers('c2')).toEqual(['native-identity'])
    restarted.upgradeNativeAliases([['legacy', 'another-identity']])
    expect(restarted.subscribers('c2')).toEqual(['legacy'])
  })

  test('subscriptions persist to disk', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'subs-'))
    const s1 = Subscriptions.inStateDir(dir); s1.add('x', 'c9')
    expect(Subscriptions.inStateDir(dir).subscribers('c9')).toEqual(['x'])
  })
})

test('channel_set_topic allows only the creator or an admin and exposes the updated topic', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'channel-owner-'))
  const subs = Subscriptions.inStateDir(dir)
  const channels = new Map<string, { id: string; name: string; topic: string | null }>([
    ['general', { id: 'bus1', name: 'general', topic: 'bus rules' }],
    ['human-questions', { id: 'human', name: 'human-questions', topic: null }],
  ])
  const edited: { id: string; topic: string; reason: string }[] = []
  const d = deps({
    subs, admins: new Set(['admin@mac', 'offline-admin@mac']),
    inboxes: new Inboxes(),
    nodeSecrets: () => ({ hashes: { mac: createHash('sha256').update('topic-test-secret').digest('hex') }, require: true }),
    topicAdmins: new Set([
      'legacy:' + JSON.stringify(['mac', 'admin-instance']),
      'native:' + JSON.stringify(['mac', 'fixture', 'codex', 'topic-admin']),
    ]),
    humanChannelId: 'human',
    channelOps: {
      resolve: async ref => channels.get(ref) ?? null,
      list: async () => [...channels.values()],
      create: async (name, topic) => {
        const result = { id: name, name, topic: topic ?? null }
        channels.set(name, result)
        return result
      },
      setTopic: async (id, topic, reason) => {
        edited.push({ id, topic, reason })
        const entry = [...channels].find(([, channel]) => channel.id === id)!
        const result = { ...entry[1], topic: topic || null }
        channels.set(entry[0], result)
        return { ...result, previousTopic: entry[1].topic }
      },
    },
  })
  const h = createWsHandlers(d)
  const owner = makeWs()
  h.message(owner, JSON.stringify({ type: 'register', name: 'owner@mac', projectPath: '/', instanceId: 'owner-instance' }))
  const outsider = register(h, 'outsider@mac')
  const admin = makeWs()
  h.message(admin, JSON.stringify({ type: 'register', name: 'admin@mac', projectPath: '/', instanceId: 'admin-instance' }))
  const nativeAdmin = makeWs()
  h.message(nativeAdmin, JSON.stringify({ type: 'registerGateway', host: 'mac', user: 'fixture', proto: 1, secret: 'topic-test-secret' }))
  h.message(nativeAdmin, JSON.stringify({ type: 'registerAgent', alias: 'codex@mac:topic-admin', kind: 'codex', conv: 'topic-admin' }))
  const actor = { name: 'owner@mac', host: 'mac', instanceId: 'owner-instance' }
  subs.recordChannelOwner('bus1', actor)
  subs.recordChannelOwner('human', actor)
  let request = 0
  async function call(ws: MockWs, type: string, fields: object = {}) {
    const requestId = 'topic-' + ++request
    h.message(ws, JSON.stringify({ type, requestId, ...fields }))
    await new Promise(resolve => setTimeout(resolve, 0))
    return msgs(ws).find(frame => frame.requestId === requestId)
  }
  expect(await call(owner, 'channelCreate', { name: 'cfd-injection', topic: '17 species' })).toMatchObject({ success: true })
  expect(await call(outsider, 'channelCreate', { name: 'cfd-injection' })).toMatchObject({ success: true })
  expect(await call(outsider, 'channelSetTopic', { channel: 'cfd-injection', topic: 'takeover' })).toMatchObject({
    success: false, data: 'not_channel_owner',
  })
  expect(await call(owner, 'channelSetTopic', { channel: 'cfd-injection', topic: 'x'.repeat(1025) })).toMatchObject({
    success: false, data: 'invalid_channel_topic',
  })
  h.message(outsider, JSON.stringify({ type: 'rename', name: 'offline-admin@mac' }))
  expect(msgs(outsider).at(-1)).toMatchObject({ type: 'error', message: 'invalid_bus_alias' })
  for (const channel of ['general', 'human-questions']) {
    expect(await call(owner, 'channelSetTopic', { channel, topic: 'owner cannot change protected topic' })).toMatchObject({ success: false, data: 'not_channel_owner' })
    expect(await call(outsider, 'channelSetTopic', { channel, topic: 'rename cannot grant rights' })).toMatchObject({ success: false, data: 'not_channel_owner' })
  }
  const nameClaimant = makeWs()
  h.message(nameClaimant, JSON.stringify({ type: 'register', name: 'offline-admin@mac', projectPath: '/', instanceId: 'not-an-admin' }))
  expect(await call(nameClaimant, 'channelSetTopic', { channel: 'general', topic: 'claimed name' })).toMatchObject({ success: false, data: 'not_channel_owner' })
  expect(edited).toEqual([])
  expect(await call(owner, 'channelSetTopic', { channel: 'cfd-injection', topic: '13 species' })).toMatchObject({ success: true })
  const list = await call(outsider, 'channelList')
  expect(JSON.parse(list.data)).toContainEqual(expect.objectContaining({ id: 'cfd-injection', topic: '13 species' }))
  expect(await call(admin, 'channelSetTopic', { channel: 'general', topic: 'legacy admin claim' })).toMatchObject({ success: false, data: 'not_channel_owner' })
  const gatewayEdit = { as: 'codex@mac:topic-admin', op: 'channelSetTopic' }
  expect(await call(nativeAdmin, 'gatewayOp', { ...gatewayEdit, channel: 'cfd-injection', topic: '' })).toMatchObject({ success: true })
  expect(await call(nativeAdmin, 'gatewayOp', { ...gatewayEdit, channel: 'general', topic: 'new rules' })).toMatchObject({ success: true })
  expect(edited).toEqual([
    { id: 'cfd-injection', topic: '13 species', reason: expect.stringContaining('owner@mac') },
    { id: 'cfd-injection', topic: '', reason: expect.stringContaining('codex@mac:topic-admin') },
    { id: 'bus1', topic: 'new rules', reason: expect.stringContaining('codex@mac:topic-admin') },
  ])
  expect(posted).toEqual([
    '**Topic changed by owner@mac**\n17 species → 13 species',
    '**Topic changed by codex@mac:topic-admin**\n13 species → (empty)',
    '**Topic changed by codex@mac:topic-admin**\nbus rules → new rules',
  ])

  h.message(owner, JSON.stringify({ type: 'rename', name: 'renamed@mac' }))
  const persisted = Subscriptions.inStateDir(dir)
  expect(persisted.isChannelOwner('cfd-injection', { name: 'renamed@mac', host: 'mac', instanceId: 'owner-instance' })).toBe(true)
  expect(persisted.isChannelOwner('cfd-injection', { name: 'renamed@mac', host: 'mac', instanceId: 'replacement' })).toBe(false)
})
