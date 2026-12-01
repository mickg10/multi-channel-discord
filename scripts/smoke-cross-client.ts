/**
 * bun run scripts/smoke-cross-client.ts           # SDK transport, no CLI accounts required
 * bun run scripts/smoke-cross-client.ts --native  # Installed CLIs, isolated homes, no live model calls
 *
 * Both modes use a private tmux server, a loopback router, and mocked Discord/DeepSeek.
 * The probe observes notifications at the MCP transport boundary and injects tool calls
 * through that same initialized MCP connection.
 */
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'
import { ChannelType } from 'discord.js'
import { mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { ChannelDispatch } from '../src/channel-dispatch.js'
import { HumanMail } from '../src/wake.js'
import { CheapDispatch, DispatchModel } from '../src/cheap-dispatch.js'
import { Inboxes } from '../src/inboxes.js'
import { NameLeases } from '../src/name-leases.js'
import { ProjectHistory, SessionManager } from '../src/sessions.js'
import { Subscriptions } from '../src/subscriptions.js'
import { SwarmChannels, type GuildChannelLike, type GuildLike } from '../src/swarm-channels.js'
import { SwarmConfig } from '../src/swarm-config.js'
import { SwarmJournal } from '../src/swarm-journal.js'
import { createSwarmCoordinator, createWsHandlers, knownSwarm, routeHumanBusMessage, type WsData, type WsDeps } from '../src/ws.js'
import type { ChannelMeta } from '../src/types.js'

const script = resolve(import.meta.path)
const root = resolve(dirname(script), '..')
const plugin = join(root, 'src/plugin.ts')
const kinds = ['claude', 'codex', 'agy', 'grok', 'opencode'] as const
type Kind = typeof kinds[number]
type Wire = { id?: string | number; method?: string; params?: unknown; result?: unknown; error?: unknown }
type ProbeData = WsData & { probe?: string }

const asJson = (value: unknown) => JSON.stringify(value)
const quote = (value: string) => "'" + value.replaceAll("'", "'\\''") + "'"

async function lines(stream: ReadableStream<Uint8Array>, onLine: (line: string) => void) {
  const decoder = new TextDecoder()
  let buffer = ''
  for await (const part of stream) {
    buffer += decoder.decode(part, { stream: true })
    let end: number
    while ((end = buffer.indexOf('\n')) !== -1) {
      onLine(buffer.slice(0, end))
      buffer = buffer.slice(end + 1)
    }
  }
}

async function proxy() {
  const child = Bun.spawn([process.execPath, plugin], {
    stdin: 'pipe', stdout: 'pipe', stderr: 'inherit',
    env: { ...process.env, DISCORD_PARENT_PID: String(process.ppid) },
  })
  const bridge = new WebSocket(process.env.SMOKE_PROBE_URL!)
  const write = (line: string) => { child.stdin.write(line + '\n'); child.stdin.flush() }
  const report = (wire: unknown) => { if (bridge.readyState === WebSocket.OPEN) bridge.send(asJson(wire)) }
  bridge.addEventListener('message', event => write(String(event.data)))
  let initialized = false
  bridge.addEventListener('open', () => { if (initialized) report({ method: 'probe/initialized' }) })
  try {
    await Promise.race([
      lines(Bun.stdin.stream(), line => {
        const frame = JSON.parse(line) as Wire
        if (frame.method === 'notifications/initialized') {
          initialized = true
          report({ method: 'probe/initialized' })
        }
        write(line)
      }),
      lines(child.stdout, line => {
        const frame = JSON.parse(line) as Wire
        if (typeof frame.id === 'string' && frame.id.startsWith('smoke:')) report(frame)
        else {
          if (frame.method === 'notifications/claude/channel') report(frame)
          process.stdout.write(line + '\n')
        }
      }),
    ])
  } finally {
    child.kill()
    bridge.close()
  }
}

async function sdkSeat() {
  const client = new Client({ name: 'loopback-smoke', version: '1' })
  await client.connect(new StdioClientTransport({
    command: process.execPath, args: [script, '--proxy'], env: process.env as Record<string, string>, stderr: 'inherit',
  }))
  await new Promise<void>(done => { process.once('SIGTERM', done); process.once('SIGHUP', done) })
  await client.close()
}

interface FakeChannel extends GuildChannelLike {
  isTextBased(): boolean
  send(payload: { content: string }): Promise<{ id: string }>
}
interface Probe {
  socket: Bun.ServerWebSocket<ProbeData>
  initialized: boolean
  pushed: string[]
}
interface Seat { key: string; name: string; kind: Kind; pull: boolean }

async function smoke(native: boolean) {
  const dir = mkdtempSync(join(tmpdir(), 'bus-cross-client-'))
  const tmux = Bun.which('tmux')
  if (!tmux) { rmSync(dir, { recursive: true, force: true }); throw new Error('tmux is required') }
  const socket = join(dir, 'tmux.sock')
  const tmuxRun = (...args: string[]) => {
    const result = Bun.spawnSync([tmux, '-S', socket, '-f', '/dev/null', ...args])
    if (result.exitCode !== 0) throw new Error(result.stderr.toString().trim())
  }
  const posts: Array<{ channel: string; content: string }> = []
  const cache = new Map<string, FakeChannel>()
  function add(id: string, name: string, type: ChannelType, parentId: string | null = null) {
    const channel: FakeChannel = {
      id, name, type, parentId, topic: null, guildId: 'fixture',
      isThread: () => false, isDMBased: () => false,
      isTextBased: () => type === ChannelType.GuildText,
      send: async payload => { posts.push({ channel: id, content: payload.content }); return { id: 'post-' + posts.length } },
      edit: async patch => { Object.assign(channel, patch); return channel },
    }
    cache.set(id, channel)
    return channel
  }
  add('bus', 'general', ChannelType.GuildText)
  add('human', 'human-questions', ChannelType.GuildText)
  for (const swarm of ['test1', 'test2']) {
    add(swarm, swarm, ChannelType.GuildCategory)
    for (const channel of ['general', 'human', 'home', 'topic']) add(swarm + '-' + channel, channel, ChannelType.GuildText, swarm)
  }
  const guild: GuildLike = {
    id: 'fixture', channels: {
      cache, fetch: async (id?: string) => id ? cache.get(id) ?? null : cache,
      create: async options => add('new-' + cache.size, options.name, options.type, options.parent ?? null),
    },
  }
  const client = { isReady: () => true, channels: { cache, fetch: async (id: string) => cache.get(id) ?? null } }
  const sessions = new SessionManager(NameLeases.inStateDir(dir))
  const config = SwarmConfig.fromObject({ swarms: { test1: {}, test2: {} } })
  const subs = new Subscriptions()
  let deps!: WsDeps
  const channels = new SwarmChannels({
    config, client, subs, busChannelId: 'bus', humanChannelId: 'human',
    knownSwarm: name => knownSwarm(deps, name),
  })
  await channels.onClientReady(guild)
  let pick = ''
  let calls = 0
  const cheap = new CheapDispatch(dir, new DispatchModel({
    key: 'fake-only', log: () => {}, fetch: async () => {
      calls++
      return Response.json({ choices: [{ message: { content: asJson({ owner: pick, escalate: false, reason: 'Fixture' }) } }] })
    },
  }))
  const roster = Object.fromEntries(kinds.map(kind => [kind + '@mac:smoke', 'smoke seat']))
  writeFileSync(join(dir, 'dispatch-roster.json'), asJson(roster))
  deps = {
    client: client as unknown as WsDeps['client'], sessions, history: new ProjectHistory(dir),
    chatId: () => null, chunkLimit: 2000, chunkMode: 'length', replyToMode: 'first',
    busChannelId: 'bus', humanChannelId: 'human', secret: 'loopback-fixture',
    swarmConfig: config, swarmChannels: channels, swarmJournal: SwarmJournal.inStateDir(dir), subs,
    channelOps: channels.createChannelOps(async () => guild),
    inboxes: Inboxes.inStateDir(dir), cheapDispatch: cheap, humanMail: new HumanMail(),
    channelDispatch: ChannelDispatch.inStateDir(dir, new Map([['test1-topic', 'agy@mac:smoke']]), new Set()),
    homeChannels: new Map(Object.keys(roster).map(name => [name, 'test1-home'])),
  }
  const coordinator = createSwarmCoordinator(dir, () => deps)
  const handlers = createWsHandlers({ ...deps, coordinator })
  const probes = new Map<string, Probe>()
  const peer: Seat = { key: 'peer', name: 'claude@mac:smoke-peer', kind: 'claude', pull: false }
  const allowed = new Set(['peer', ...kinds.flatMap(kind => [kind, kind + '-pull'])])
  const pending = new Map<string, (frame: Wire) => void>()
  const server = Bun.serve<ProbeData>({
    hostname: '127.0.0.1', port: 0,
    fetch(req, listener) {
      const path = new URL(req.url).pathname
      if (path === '/v1/models') return Response.json({ object: 'list', data: [] })
      if (path === '/v1/responses' && req.method === 'POST') {
        // Give headless Codex a local in-progress turn while its MCP connection is exercised.
        let timer: ReturnType<typeof setInterval> | undefined
        const stream = new ReadableStream({
          start(controller) {
            const heartbeat = new TextEncoder().encode(': loopback smoke\n\n')
            controller.enqueue(heartbeat)
            timer = setInterval(() => controller.enqueue(heartbeat), 1000)
            timer.unref()
          },
          cancel() { clearInterval(timer) },
        })
        return new Response(stream, { headers: { 'Content-Type': 'text/event-stream' } })
      }
      if (path !== '/' && !path.startsWith('/probe/')) return new Response(null, { status: 404 })
      const probe = path.startsWith('/probe/') ? path.slice(7) : undefined
      if (probe && !allowed.has(probe)) return new Response(null, { status: 404 })
      if (listener.upgrade(req, { data: { sessionName: null, sendCallback: null, probe } })) return
      return new Response(null, { status: 400 })
    },
    websocket: {
      open(ws) {
        if (ws.data.probe) probes.set(ws.data.probe, { socket: ws, initialized: false, pushed: [] })
        else handlers.open(ws)
      },
      message(ws, raw) {
        const key = ws.data.probe
        if (!key) { handlers.message(ws, raw); return }
        const wire = JSON.parse(String(raw)) as Wire
        const probe = probes.get(key)!
        if (wire.method === 'probe/initialized') probe.initialized = true
        if (wire.method === 'notifications/claude/channel') probe.pushed.push(String((wire.params as { content: string }).content))
        if (typeof wire.id === 'string') pending.get(wire.id)?.(wire)
      },
      pong(ws) { if (!ws.data.probe) handlers.pong(ws) },
      close(ws) {
        if (!ws.data.probe) handlers.close(ws)
        else if (probes.get(ws.data.probe)?.socket === ws) probes.delete(ws.data.probe)
      },
    },
  })
  const url = `ws://127.0.0.1:${server.port}`
  const seats: Seat[] = kinds.flatMap(kind => [false, true].map(pull => ({
    key: pull ? kind + '-pull' : kind, name: kind + '@mac:smoke' + (pull ? '-pull' : ''), kind, pull,
  })))
  const deadline = async (predicate: () => boolean, waitMs = 2500) => {
    const end = Date.now() + waitMs
    do {
      if (predicate()) return true
      await Bun.sleep(20)
    } while (Date.now() < end)
    return false
  }
  const ready = (seat: Seat) => probes.get(seat.key)?.initialized && sessions.getSwarm(seat.name) === 'test1'
  let sequence = 0
  async function tool(seat: Seat, name: string, args: Record<string, unknown>) {
    const probe = probes.get(seat.key)
    if (!probe) throw new Error(seat.key + ' has no MCP connection')
    const id = 'smoke:' + ++sequence
    let frame: Wire | undefined
    pending.set(id, msg => { frame = msg })
    try {
      probe.socket.send(asJson({ jsonrpc: '2.0', id, method: 'tools/call', params: { name, arguments: args } }))
      if (!await deadline(() => !!frame, 5000)) throw new Error(seat.key + ' timed out in ' + name)
      const result = frame!.result as { isError?: boolean; content?: Array<{ text?: string }> } | undefined
      if (frame!.error || result?.isError) throw new Error(seat.key + ': ' + (result?.content?.[0]?.text ?? name + ' failed'))
      return asJson(result)
    } finally { pending.delete(id) }
  }

  function launch(seat: Seat) {
    const seatDir = join(dir, seat.key)
    mkdirSync(seatDir)
    const workspace = join(seatDir, 'workspace')
    mkdirSync(workspace)
    const path = process.env.PATH ?? '/usr/bin:/bin'
    const env: Record<string, string> = {
      HOME: seatDir, PATH: path, TERM: 'xterm-256color', XDG_CONFIG_HOME: join(seatDir, 'config'),
      XDG_DATA_HOME: join(seatDir, 'data'), XDG_STATE_HOME: join(seatDir, 'state'), XDG_CACHE_HOME: join(seatDir, 'cache'),
      DISCORD_AGENT: seat.kind, DISCORD_HOST_LABEL: 'mac', DISCORD_SESSION_NAME: seat.name,
      DISCORD_INSTANCE_ID: seat.key, DISCORD_STATE_DIR: join(seatDir, 'bus'),
      DISCORD_ROUTER_URL: url, DISCORD_ROUTER_SECRET: 'loopback-fixture',
      DISCORD_MODE: seat.pull ? 'pull' : 'push', SMOKE_PROBE_URL: url + '/probe/' + seat.key,
    }
    const proxyArgs = [process.execPath, script, '--proxy']
    let cmd = [process.execPath, script, '--sdk']
    if (native && seat !== peer) {
      const executable = Bun.which(seat.kind)
      if (!executable) return
      cmd = [executable]
      const config = { mcpServers: { discord: { command: proxyArgs[0], args: proxyArgs.slice(1) } } }
      if (seat.kind === 'opencode') {
        env.OPENCODE_CONFIG_CONTENT = asJson({
          experimental: { location_idle_timeout: false },
          mcp: { discord: { type: 'local', enabled: true, command: proxyArgs } },
        })
        cmd.push('--standalone', workspace)
      } else if (seat.kind === 'claude') {
        const file = join(seatDir, 'mcp.json')
        writeFileSync(file, asJson(config))
        env.ANTHROPIC_AUTH_TOKEN = 'fixture'
        env.ANTHROPIC_BASE_URL = `http://127.0.0.1:${server.port}`
        env.DISABLE_AUTOUPDATER = '1'
        writeFileSync(join(seatDir, '.claude.json'), asJson({
          hasCompletedOnboarding: true, theme: 'dark', projects: { [realpathSync(workspace)]: { hasTrustDialogAccepted: true } },
        }))
        cmd.push('--mcp-config', file, '--strict-mcp-config', '--dangerously-load-development-channels', 'server:discord')
      } else if (seat.kind === 'codex') {
        env.CODEX_HOME = seatDir
        env.OPENAI_API_KEY = 'fixture'
        const http = `http://127.0.0.1:${server.port}/v1`
        env.OPENAI_BASE_URL = http
        writeFileSync(join(seatDir, 'config.toml'), [
          'model = "fixture"', 'model_provider = "smoke"',
          '[model_providers.smoke]', 'name = "Loopback fixture"', `base_url = ${asJson(http)}`,
          'env_key = "OPENAI_API_KEY"', 'wire_api = "responses"',
          '[mcp_servers.discord]', `command = ${asJson(proxyArgs[0])}`, `args = ${asJson(proxyArgs.slice(1))}`,
          `env = { ${Object.entries({ ...env, TMUX: socket + ',0,0' }).map(([key, value]) => key + ' = ' + asJson(value)).join(', ')} }`,
          `[projects.${asJson(realpathSync(workspace))}]`, 'trust_level = "trusted"',
        ].join('\n') + '\n')
        cmd.push('exec', '--json', '--ephemeral', '--skip-git-repo-check', 'Wait for the local smoke test.')
      } else if (seat.kind === 'grok') {
        env.XAI_API_KEY = 'fixture'
        const http = `http://127.0.0.1:${server.port}`
        env.GROK_XAI_API_BASE_URL = http + '/v1'
        env.GROK_CLI_BASE_URL = http
        env.GROK_MODELS_BASE_URL = http
        env.GROK_MODELS_LIST_URL = http + '/v1/models'
        cmd.push('--leader-socket', join(seatDir, 'grok.sock'))
        const add = Bun.spawnSync([executable, 'mcp', 'add', '--scope', 'user', 'discord', '--', ...proxyArgs], { env, cwd: workspace })
        if (add.exitCode !== 0) return
      } else {
        const configDir = join(seatDir, '.gemini', 'config')
        mkdirSync(configDir, { recursive: true })
        writeFileSync(join(configDir, 'mcp_config.json'), asJson(config))
      }
    }
    const launcher = join(seatDir, 'launch')
    writeFileSync(launcher, '#!/bin/bash\nexec /usr/bin/env -i TMUX="$TMUX" TMUX_PANE="$TMUX_PANE" ' +
      [...Object.entries(env).map(([key, value]) => key + '=' + value), ...cmd].map(quote).join(' ') + '\n', { mode: 0o700 })
    tmuxRun('new-window', '-d', '-t', '=test1:', '-n', seat.key, '-c', workspace, launcher)
  }

  const results = new Map<Kind, string[]>()
  const pushSeats = seats.filter(seat => !seat.pull)
  const cols = ['pushed to=', 'channel_post to=', 'channel_post passive', 'check_inbox pull', 'home mirror', 'cheap dispatch (default)', 'tmux reregister']
  const pushed = (seat: Seat, marker: string) => probes.get(seat.key)?.pushed.includes(marker) ?? false
  const assert = (value: boolean) => { if (!value) throw new Error('unexpected routing outcome') }
  async function cell(kind: Kind, idx: number, fn: () => Promise<void>) {
    try { await fn(); results.get(kind)![idx] = 'PASS' } catch (err) {
      results.get(kind)![idx] = 'FAIL'
      process.stderr.write(`${kind} ${cols[idx]}: ${err instanceof Error ? err.message : 'failed'}\n`)
    }
  }
  try {
    tmuxRun('new-session', '-d', '-s', 'test1', '-n', 'anchor', '-x', '120', '-y', '40', '/bin/sleep 300')
    tmuxRun('set-option', '-g', 'remain-on-exit', 'on')
    launch(peer)
    for (const seat of seats) launch(seat)
    if (!await deadline(() => !!ready(peer), 7000)) throw new Error('fixture peer did not connect')
    if (native) {
      for (const seat of seats.filter(seat => seat.kind === 'claude')) {
        const target = `=test1:${seat.key}`
        const screen = () => Bun.spawnSync([tmux, '-S', socket, 'capture-pane', '-p', '-t', target]).stdout.toString()
        // Only acknowledge the known trust/development prompts in this temporary workspace.
        if (await deadline(() => screen().includes('Yes, I trust this folder'), 1500)) tmuxRun('send-keys', '-t', target, 'Enter')
        if (await deadline(() => screen().includes('I am using this for local development'), 1500)) {
          tmuxRun('send-keys', '-t', target, 'Enter')
        }
      }
    }
    await deadline(() => seats.every(seat => ready(seat)), native ? 12_000 : 7_000)
    const live = pushSeats.filter(seat => ready(seat))
    for (const seat of [...live, peer]) subs.add(seat.name, 'test1-topic')
    if (native) for (const seat of seats.filter(seat => !ready(seat))) {
      const screen = Bun.spawnSync([tmux, '-S', socket, 'capture-pane', '-p', '-t', `=test1:${seat.key}`]).stdout.toString()
      const reason = /(?:log[ -]?in|sign[ -]?in|authentication|authenticate|API key|OAuth)/i.test(screen)
        ? 'login or authentication prompt'
        : /(?:welcome|onboarding|theme|trust|permissions)/i.test(screen) ? 'onboarding prompt' : 'MCP initialization not observed'
      process.stderr.write(`${seat.key}: ${reason}\n`)
    }
    for (const seat of pushSeats) {
      results.set(seat.kind, cols.map(() => 'BLOCKED'))
      if (!ready(seat)) continue
      const sender = peer
      const pull = seats.find(other => other.kind === seat.kind && other.pull)!
      const noOtherPush = (marker: string) => [...live, peer].filter(other => other !== seat).every(other => !pushed(other, marker))
      await cell(seat.kind, 0, async () => {
        const text = 'direct-' + seat.kind
        await tool(sender, 'bus_post', { to: seat.name, text })
        assert(await deadline(() => pushed(seat, text)) && noOtherPush(text))
      })
      await cell(seat.kind, 1, async () => {
        const text = 'topic-directed-' + seat.kind
        await tool(sender, 'channel_post', { channel: 'topic', to: seat.name, text })
        assert(await deadline(() => pushed(seat, text)) && noOtherPush(text))
        const reply = 'topic-reply-' + seat.kind
        await tool(seat, 'channel_post', { channel: 'topic', to: sender.name, text: reply })
        assert(await deadline(() => pushed(sender, reply)))
      })
      await cell(seat.kind, 2, async () => {
        const text = 'topic-passive-' + seat.kind
        await tool(seat, 'channel_post', { channel: 'topic', text })
        await Bun.sleep(75)
        assert(posts.some(post => post.channel === 'test1-topic' && post.content.includes(text)) && [...live, peer].every(other => !pushed(other, text)))
      })
      if (ready(pull)) await cell(seat.kind, 3, async () => {
        const text = 'inbox-' + seat.kind
        await tool(seat, 'bus_post', { to: pull.name, text })
        assert((await tool(pull, 'check_inbox', {})).includes(text) && !pushed(pull, text))
        assert(!(await tool(pull, 'check_inbox', {})).includes(text))
      })
      await cell(seat.kind, 4, async () => {
        const text = 'home-' + seat.kind
        await tool(seat, 'bus_post', { to: sender.name, text })
        assert(posts.some(post => post.channel === 'test1-home' && post.content.includes(text)) && await deadline(() => pushed(sender, text)))
      })
    }
    const human = (id: string, channel: string): ChannelMeta => ({ message_id: id, chat_id: channel, channel: 'general', from_human: 'true' })
    const test1Text = 'Synthetic test1 human message belongs on the coordinator path.'
    routeHumanBusMessage(test1Text, human('test1-human-post', 'test1-human'), sessions, undefined, { ...deps, coordinator }, 'test1')
    assert(!!coordinator.get('test1', 'test1-human-post') && calls === 0)
    const dispatcher = live.find(seat => seat.kind === 'agy')
    if (!dispatcher) throw new Error('agy push seat required for the channel dispatcher smoke')
    const topicAudience = [...live, peer].map(seat => seat.name)
    const routeTopic = (id: string, body: string) =>
      routeHumanBusMessage(body, human(id, 'test1-topic'), sessions, topicAudience, { ...deps, coordinator }, 'test1')
    const onText = 'Synthetic coordinator-only topic post.'
    await tool(dispatcher, 'channel_dispatch', { channel: 'test1-topic', mode: 'on' })
    assert(routeTopic('channel-dispatch-on', onText).join() === dispatcher.name)
    assert(await deadline(() => pushed(dispatcher, onText)))
    assert([...live, peer].every(seat => seat === dispatcher || !pushed(seat, onText)))
    await tool(dispatcher, 'dispatch', { message_id: 'channel-dispatch-on', to: [peer.name] })
    assert(await deadline(() => pushed(peer, onText)))
    await tool(dispatcher, 'channel_dispatch', { channel: 'test1-topic', mode: 'off' })
    const offText = 'Synthetic interactive topic broadcast.'
    assert(routeTopic('channel-dispatch-off', offText).sort().join() === topicAudience.sort().join())
    assert(await deadline(() => [...live, peer].every(seat => pushed(seat, offText))))
    assert(!coordinator.get('test1', 'channel-dispatch-on') && !coordinator.get('test1', 'channel-dispatch-off') && calls === 0)

    tmuxRun('rename-session', '-t', '=test1', 'test2')
    await deadline(() => live.every(seat => sessions.getSwarm(seat.name) === 'test2'), 14_000)
    for (const seat of live) await cell(seat.kind, 6, async () => { assert(sessions.getSwarm(seat.name) === 'test2') })

    tmuxRun('rename-session', '-t', '=test2', 'agents')
    await deadline(() => live.every(seat => sessions.getSwarm(seat.name) === 'default'), 14_000)
    for (const seat of live) await cell(seat.kind, 5, async () => {
      const text = 'Please route this synthetic release note to ' + seat.kind
      pick = seat.name
      const before = calls
      routeHumanBusMessage(text, human('dispatch-' + seat.kind, 'bus'), sessions, undefined, { ...deps, coordinator }, 'default')
      assert(await deadline(() => pushed(seat, text)) && calls === before + 1)
    })
    process.stdout.write(`\n${native ? 'Native CLI MCP transport' : 'SDK transport with real bus plugins'}\n`)
    process.stdout.write('| CLI | ' + cols.join(' | ') + ' |\n|' + cols.map(() => '---').concat('---').join('|') + '|\n')
    for (const [kind, row] of results) process.stdout.write('| ' + kind + ' | ' + row.join(' | ') + ' |\n')
    process.stdout.write('test1 coordinator precedence: PASS (no model call)\n')
    process.stdout.write('test1 per-channel dispatcher on/off and dispatch: PASS\n')
    if ([...results.values()].some(row => row.some(mark => mark !== 'PASS'))) process.exitCode = 1
  } finally {
    try { tmuxRun('kill-server') } catch { /* Isolated server already stopped. */ }
    await server.stop(true)
    rmSync(dir, { recursive: true, force: true })
  }
}

if (process.argv.includes('--proxy')) await proxy()
else if (process.argv.includes('--sdk')) await sdkSeat()
else await smoke(process.argv.includes('--native'))
