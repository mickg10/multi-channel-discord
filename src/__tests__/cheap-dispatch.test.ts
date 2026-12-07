import { afterEach, expect, test } from 'bun:test'
import { existsSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import {
  CheapDispatch, DEFAULT_DISPATCH_OWNER, DEFAULT_DISPATCH_TIMEOUT_MS, DISPATCH_ROSTER,
  DispatchModel, configuredCheapDispatch, dispatchUserPrompt, redactDispatchText,
} from '../cheap-dispatch.js'
import { Inboxes } from '../inboxes.js'
import { SessionManager, ProjectHistory } from '../sessions.js'
import type { ChannelMeta } from '../types.js'
import { formatInboxLine, HumanMail } from '../wake.js'
import { createWsHandlers, recoverCheapDispatch, routeHumanBusMessage, type WsDeps, type WsLike } from '../ws.js'

const chosen = 'codex@mac'
const legacy = 'claude@mac:ops-tmux-fixer'
const elected = 'claude@mac:discord-integrator'
const defaultOwner = DEFAULT_DISPATCH_OWNER
const body = 'Please review the routine integration notes for this week.'
const meta: ChannelMeta = { from_human: 'true', message_id: 'post', chat_id: 'room', channel: 'general' }
const dirs: string[] = []
afterEach(() => {
  for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true })
})

type MockFetch = (...args: Parameters<typeof fetch>) => ReturnType<typeof fetch>
function response(owner = chosen, escalate = false) {
  return Response.json({ choices: [{ message: { content: JSON.stringify({ owner, escalate, reason: 'Integration notes' }) } }] })
}
function fixture(options: { fetch?: MockFetch; timeoutMs?: number; enabled?: boolean; dispatcher?: string;
  channelOwner?: string; elected?: string; dir?: string; dispatchExclude?: ReadonlySet<string> } = {}) {
  const dir = options.dir ?? mkdtempSync(join(tmpdir(), 'mcd-cheap-dispatch-'))
  if (!options.dir) dirs.push(dir)
  const logs: Record<string, unknown>[] = []
  const decisions: string[] = []
  const notes: string[] = []
  const dispatch = options.enabled === false ? undefined : new CheapDispatch(dir, new DispatchModel({
    key: 'fixture-key',
    fetch: options.fetch ?? (async () => response()),
    timeoutMs: options.timeoutMs,
    log: event => logs.push(event),
  }))
  const deps: WsDeps = {
    sessions: new SessionManager(), history: new ProjectHistory(dir),
    stateDir: dir, inboxes: Inboxes.inStateDir(dir), client: {} as WsDeps['client'],
    chatId: () => null, chunkLimit: 2000, chunkMode: 'length', replyToMode: 'first',
    cheapDispatch: dispatch,
    dispatcher: options.dispatcher,
    dispatchExclude: options.dispatchExclude,
    channelOwners: options.channelOwner ? new Map([['room', options.channelOwner]]) : undefined,
    onRouteNote: note => { notes.push(note) },
    onAsyncRouteNote: (_meta, note) => { decisions.push(note) },
    ...(options.elected && { coordinator: { election: {
      holder: () => ({ master: options.elected }),
      registeredConnection: () => false,
      disconnect: () => {},
    } } as unknown as WsDeps['coordinator'] }),
  }
  const handlers = createWsHandlers(deps)
  let next = 0
  function connect(name: string) {
    const frames: Array<{ type: string; content?: string; meta?: ChannelMeta; success?: boolean; data?: string }> = []
    const ws: WsLike = { data: { sessionName: null, sendCallback: null }, send: raw => frames.push(JSON.parse(raw)) }
    const send = (frame: Record<string, unknown>) => handlers.message(ws, JSON.stringify(frame))
    send({ type: 'register', name, instanceId: 'instance-' + ++next, projectPath: '/pilot' })
    return { send, frames, disconnect: () => handlers.close(ws), mail: () => frames.filter(frame => frame.type === 'message') }
  }
  function route(text = body, message = meta, audience?: readonly string[]) {
    return routeHumanBusMessage(text, message, deps.sessions, audience, deps)
  }
  async function finish() {
    const deadline = Date.now() + 1000
    while (dispatch?.inFlight.size) {
      if (Date.now() > deadline) throw new Error('decision did not settle')
      await Bun.sleep(1)
    }
  }
  return { dir, logs, notes, decisions, dispatch, deps, connect, route, finish }
}

test('flag-off parity and non-default channel owner preserve legacy routing', () => {
  for (const enabled of [false, true]) {
    const f = fixture({ enabled, channelOwner: legacy })
    const owner = f.connect(legacy)
    const other = f.connect(chosen)
    expect(f.route()).toEqual([legacy])
    expect(owner.mail()[0]?.meta?.routed).toBe('dispatcher')
    expect(other.mail()).toHaveLength(0)
    expect(f.logs).toHaveLength(0)
  }
})

test('an excluded explicit channel owner still receives untagged posts in its channel', () => {
  for (const owner of ['claude@nas642:src', defaultOwner]) {
    for (const enabled of [true, false]) {
      const f = fixture({
        enabled, channelOwner: owner, dispatcher: legacy, dispatchExclude: new Set([owner]),
        fetch: async () => { throw new Error('an explicitly assigned channel should bypass cheap dispatch') },
      })
      const assigned = f.connect(owner)
      const legacyDispatcher = f.connect(legacy)
      expect(f.route()).toEqual([owner])
      expect(assigned.mail()).toHaveLength(1)
      expect(legacyDispatcher.mail()).toHaveLength(0)
      expect(f.logs).toHaveLength(0)
    }
  }
})

test('cheap dispatch excludes roster picks, owner hints, and legacy fallbacks', async () => {
  const excluded = 'claude@nas642:src'
  let prompt = ''
  const f = fixture({
    dispatcher: excluded, dispatchExclude: new Set([excluded]),
    fetch: async (_url, options) => {
      prompt = JSON.parse(String(options?.body)).messages[0].content
      return response(excluded)
    },
  })
  const restricted = f.connect(excluded)
  const master = f.connect(defaultOwner)
  expect(f.route()).toEqual([])
  await f.finish()
  expect(prompt).toContain('Roster')
  expect(prompt).not.toContain(excluded)
  expect(restricted.mail()).toHaveLength(0)
  expect(master.mail()).toHaveLength(1)
  expect(f.logs.find(log => log.event === 'cheap_dispatch')).toMatchObject({ owner: defaultOwner, error: 'unknown_owner' })
})

test('precheck and legacy routing skip excluded dispatchers', () => {
  const excluded = new Set([defaultOwner])
  for (const enabled of [true, false]) {
    const f = fixture({
      enabled, dispatcher: enabled ? legacy : defaultOwner, dispatchExclude: excluded,
    })
    const restricted = f.connect(defaultOwner)
    const worker = f.connect(legacy)
    expect(f.route('x'.repeat(351))).toEqual([legacy])
    expect(restricted.mail()).toHaveLength(0)
    expect(worker.mail()).toHaveLength(1)
  }
})

test('long post and short reply without context escalate synchronously without an API call', () => {
  const f = fixture({ fetch: async () => { throw new Error('fetch should not run') } })
  const master = f.connect(defaultOwner)
  expect(f.route('x'.repeat(351))).toEqual([defaultOwner])
  expect(f.route('yes', { ...meta, message_id: 'short' })).toEqual([defaultOwner])
  expect(master.mail().map(frame => frame.meta?.dispatch_rule)).toEqual(['long_post', 'short_no_context'])
})

test('async route emits per-message notes and honors model escalation', async () => {
  const f = fixture({ fetch: async () => response(chosen, true) })
  const master = f.connect(defaultOwner)
  const other = f.connect(chosen)
  expect(f.route()).toEqual([])
  expect(f.notes).toEqual(['dispatching'])
  await f.finish()
  const received = master.mail()[0]!
  expect(received.meta).toMatchObject({ routed: 'cheap-dispatch', to: defaultOwner, dispatch_escalate: 'true' })
  expect(formatInboxLine({ content: received.content!, meta: received.meta!, at: '' })).toContain('Dispatch (model_escalation): Integration notes')
  expect(other.mail()).toHaveLength(0)
  expect(f.decisions).toEqual([`routed to ${defaultOwner} (cheap dispatch)`])
  expect(JSON.stringify(f.logs)).not.toContain(body)
  expect(JSON.stringify(f.logs)).not.toContain('fixture-key')
})

const failures: Array<[string, MockFetch, string]> = [
  ['ECONNREFUSED', async () => { throw new Error('ECONNREFUSED private details') }, 'network_error'],
  ['timeout', async () => new Promise<Response>(() => {}), 'timeout'],
  ['HTTP 500', async () => new Response('', { status: 500 }), 'http_500'],
  ['HTTP 429', async () => new Response('', { status: 429 }), 'http_429'],
  ['garbage', async () => new Response('non-JSON response'), 'bad_json'],
  ['bad decision JSON', async () => Response.json({ choices: [{ message: { content: 'oops' } }] }), 'bad_json'],
  ['unknown owner', async () => response('not-a-known-session'), 'unknown_owner'],
]
for (const [name, fetch, code] of failures) {
  test(`failure injection: ${name} still delivers through the legacy dispatcher`, async () => {
    const f = fixture({ fetch, timeoutMs: 5, dispatcher: legacy })
    const a = f.connect(legacy)
    const b = f.connect(defaultOwner)
    f.route()
    await f.finish()
    expect(a.mail()[0]?.content).toBe(body)
    expect(b.mail()).toHaveLength(0)
    expect(f.logs).toContainEqual(expect.objectContaining({ rule: 'fallback', owner: legacy, error: code }))
  })
}

test('chosen owner offline falls through to default owner', async () => {
  let answer!: (value: Response) => void
  const f = fixture({ fetch: async () => new Promise(resolve => { answer = resolve }) })
  const a = f.connect(chosen)
  const b = f.connect(defaultOwner)
  f.route()
  a.disconnect()
  answer(response())
  await f.finish()
  expect(b.mail()[0]?.content).toBe(body)
  expect(a.mail()).toHaveLength(0)
})

test('restart fallback selects elected master, then channel owner, then queues when all are offline', () => {
  const f = fixture({ elected })
  const a = f.connect(elected)
  const job = { id: 'restart-1', text: body, meta, swarm: 'default' }
  f.dispatch!.begin(job)
  recoverCheapDispatch(f.deps)
  expect(a.mail()[0]?.content).toBe(body)

  const next = fixture({ elected, channelOwner: legacy })
  const b = next.connect(legacy)
  next.dispatch!.begin({ ...job, id: 'restart-2' })
  recoverCheapDispatch(next.deps)
  expect(b.mail()[0]?.content).toBe(body)
  b.disconnect()
  next.dispatch!.begin({ ...job, id: 'restart-3' })
  recoverCheapDispatch(next.deps)
  expect(next.deps.inboxes!.list(defaultOwner)[0]?.content).toBe(body)
  expect(next.logs.at(-1)?.error).toBe('no_live_target')
})

test('crash between persist and deliver recovers text exactly once after restart, even with flag off', () => {
  const f = fixture()
  f.dispatch!.begin({ id: 'post', text: body, meta, swarm: 'default' })
  const reopened = configuredCheapDispatch(f.dir, { DISCORD_CHEAP_DISPATCH: '0' })!
  const boot = { ...f.deps, cheapDispatch: reopened, inboxes: Inboxes.inStateDir(f.dir), humanMail: new HumanMail() }
  expect(reopened.enabled).toBe(false)
  recoverCheapDispatch(boot)
  recoverCheapDispatch(boot)
  expect(boot.inboxes.list(defaultOwner).map(entry => entry.content)).toEqual([body])
  expect(boot.humanMail.get('post', 'default')?.content).toBe(body)
  expect(reopened.unresolved()).toHaveLength(0)
  expect(existsSync(join(f.dir, 'cheap-dispatch-pending.json'))).toBe(false)
})

test('only the chosen owner can bounce once, with original text and a bounced marker', async () => {
  const f = fixture()
  const owner = f.connect(chosen)
  const other = f.connect(legacy)
  const master = f.connect(defaultOwner)
  f.route()
  await f.finish()
  other.send({ type: 'dispatchBounce', requestId: 'no', messageId: 'post' })
  expect(other.frames.at(-1)).toMatchObject({ success: false, data: 'bounce_not_owner' })
  owner.send({ type: 'dispatchBounce', requestId: 'yes', messageId: 'post' })
  owner.send({ type: 'dispatchBounce', requestId: 'again', messageId: 'post' })
  expect(master.mail()).toHaveLength(1)
  expect(master.mail()[0]).toMatchObject({ content: body, meta: { routed: 'bounced' } })
  expect(owner.frames.at(-1)).toMatchObject({ success: false, data: 'already_bounced' })
})

test('circuit breaker opens, permits one half-open probe, and closes on success', async () => {
  let clock = 100
  let calls = 0
  let resolveProbe!: (value: Response) => void
  const logs: Record<string, unknown>[] = []
  const model = new DispatchModel({
    key: 'fixture', now: () => clock, log: event => logs.push(event), cooldownMs: 60,
    fetch: async () => {
      if (++calls < 4) return new Response('', { status: 500 })
      return new Promise<Response>(resolve => { resolveProbe = resolve })
    },
  })
  const input = { text: body, recent: [], channel: 'general', roles: DISPATCH_ROSTER, known: new Set([chosen]), fallback: legacy }
  for (let i = 0; i < 3; i++) await model.choose(input)
  expect((await model.choose(input)).error).toBe('breaker_open')
  clock += 60
  const probe = model.choose(input)
  expect((await model.choose(input)).error).toBe('breaker_half_open')
  resolveProbe(response())
  expect((await probe).decision.owner).toBe(chosen)
  expect(calls).toBe(4)
  expect(logs.map(log => log.to)).toEqual(['open', 'half-open', 'closed'])
  expect(DEFAULT_DISPATCH_TIMEOUT_MS).toBe(3000)
})

test('prompt redacts labeled, IPv4, legacy and long tokens before bounding each input', () => {
  const long = 'a'.repeat(32)
  const input = `192.168.0.1 a96bz4q2 apple.private passWord = "two words" secret: abc API_KEY='xyz' token=${long} -${long}`
  const clean = redactDispatchText(input)
  expect(clean).toContain('[IP]')
  for (const term of ['192.168.0.1', 'apple.private', 'two words', 'a96bz4q2', long, 'xyz', 'abc']) {
    expect(clean).not.toContain(term)
  }
  const prompt = dispatchUserPrompt('general', ['first', 'b'.repeat(190) + long, input], input)
  expect(prompt).not.toContain('first')
  expect(prompt).not.toContain(long)
})

test('reply with useful recent bot context reaches the model, even under 25 characters', async () => {
  const f = fixture({ fetch: async (_url, options) => {
    const request = JSON.parse(String(options?.body))
    expect(request.messages[1].content).toContain('Review the release checklist')
    expect(request.response_format).toEqual({ type: 'json_object' })
    expect(request.thinking).toEqual({ type: 'disabled' })
    return response(defaultOwner, false)
  } })
  f.dispatch!.remember('room', 'Review the release checklist')
  for (const note of ['dispatching', 'routed to X (cheap dispatch)', 'not routed: offline', '⏸ Queued: no live master']) {
    f.dispatch!.remember('room', note)
  }
  expect(f.dispatch!.context('room')).toEqual(['Review the release checklist'])
  const owner = f.connect(defaultOwner)
  expect(f.route('yes')).toEqual([])
  await f.finish()
  expect(owner.mail()[0]?.meta).toMatchObject({ to: defaultOwner, dispatch_escalate: 'true', dispatch_rule: 'model_escalation' })
})

test('restart after inbox commit recognizes the saved delivery without enqueuing a duplicate', () => {
  const f = fixture()
  const job = { id: 'post', text: body, meta, swarm: 'default' }
  f.dispatch!.begin(job)
  const key = JSON.stringify(['cheap-dispatch', 'default', 'post'])
  f.deps.inboxes!.commit([{ name: chosen, content: body, meta }], {
    key, result: { publish_id: key, committed: [chosen] }, at: 1, durable: true,
  })
  const restarted = fixture({ dir: f.dir })
  recoverCheapDispatch(restarted.deps)
  expect(restarted.deps.inboxes!.list(chosen).map(entry => entry.content)).toEqual([body])
  expect(restarted.deps.inboxes!.list(defaultOwner)).toHaveLength(0)
  expect(restarted.dispatch?.routed('post')?.owner).toBe(chosen)
  expect(restarted.dispatch?.unresolved()).toHaveLength(0)
})

test('known in-swarm specialist can be chosen on a topic without a subscription', async () => {
  const f = fixture({ fetch: async (_url, options) => {
    const request = JSON.parse(String(options?.body))
    expect(request.messages[0].content).toContain(chosen + ' - ')
    return response()
  } })
  const specialist = f.connect(chosen)
  const subscriber = f.connect(legacy)
  f.route(body, meta, [legacy])
  await f.finish()
  expect(specialist.mail()[0]?.meta?.to).toBe(chosen)
  expect(subscriber.mail()).toHaveLength(0)
})

test('state I/O failure before and after inbox commit still returns the delivered owner', () => {
  const f = fixture({ dispatcher: legacy })
  const owner = f.connect(legacy)
  mkdirSync(join(f.dir, 'cheap-dispatch-pending.json.tmp'))
  mkdirSync(join(f.dir, 'cheap-dispatch-completed.json.tmp'))
  expect(f.route()).toEqual([legacy])
  expect(owner.mail()).toHaveLength(1)
  expect(f.notes).toEqual([`routed to ${legacy} (cheap dispatch)`])
  expect(f.logs).toContainEqual(expect.objectContaining({ error: 'pending_write_failed' }))
  expect(f.deps.inboxes!.publish(JSON.stringify(['cheap-dispatch', 'default', 'post']))).toBeDefined()
})

test('breaker reopens on a failed probe but content errors leave the transport available', async () => {
  let clock = 100
  let calls = 0
  const logs: Record<string, unknown>[] = []
  const model = new DispatchModel({
    key: 'fixture', now: () => clock, cooldownMs: 60, failureLimit: 1, log: event => logs.push(event),
    fetch: async () => {
      calls++
      if (calls === 1) return response('unknown')
      if (calls === 2) return Response.json({ choices: [{ message: { content: 'invalid' } }] })
      return new Response('', { status: 500 })
    },
  })
  const input = { text: body, recent: [], channel: 'general', roles: DISPATCH_ROSTER, known: new Set([chosen]), fallback: legacy }
  expect((await model.choose(input)).error).toBe('unknown_owner')
  expect((await model.choose(input)).error).toBe('bad_json')
  expect(logs).toHaveLength(0)
  expect((await model.choose(input)).error).toBe('http_500')
  expect((await model.choose(input)).error).toBe('breaker_open')
  clock += 60
  expect((await model.choose(input)).error).toBe('http_500')
  expect(logs.map(log => log.to)).toEqual(['open', 'half-open', 'open'])
  expect((await model.choose(input)).error).toBe('breaker_open')
  expect(calls).toBe(4)
})
