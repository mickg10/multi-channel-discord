import { afterAll, describe, expect, test } from 'bun:test'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { NameLeases } from '../name-leases.js'
import {
  buildRegisterFrame,
  detectSwarmAndPaneSync,
  formatBusSessionLine,
  parseTmuxPanes,
  registerWakePane,
  registerWakeSocket,
} from '../plugin.js'
import { ProjectHistory, SessionManager } from '../sessions.js'
import { SwarmConfig } from '../swarm-config.js'
import { SwarmJournal } from '../swarm-journal.js'
import { createSwarmCoordinator, createWsHandlers, type WsDeps, type WsLike } from '../ws.js'

const dirs: string[] = []
function tempDir(): string {
  const d = mkdtempSync(join(tmpdir(), 'lease-reclaim-'))
  dirs.push(d)
  return d
}
afterAll(() => {
  for (const d of dirs) rmSync(d, { recursive: true, force: true })
})

const SOCK_A = '/tmp/tmux-1000/default'
const SOCK_B = '/tmp/tmux-1000/alt'

interface Peer {
  ws: WsLike
  frames: Record<string, unknown>[]
  send(frame: object): void
  close(): void
}

function makeRouter(dir: string, opts: {
  swarmConfig?: SwarmConfig
  withCoordinator?: boolean
  leases?: NameLeases
} = {}) {
  const leases = opts.leases ?? NameLeases.inStateDir(dir)
  const sessions = new SessionManager(leases)
  const swarmJournal = SwarmJournal.inStateDir(dir)
  const client = {
    channels: {
      fetch: async () => ({
        isTextBased: () => true,
        send: async () => ({ id: 'msg-1' }),
      }),
    },
  } as unknown as WsDeps['client']

  let depsRef!: WsDeps
  const coordinator = opts.withCoordinator ? createSwarmCoordinator(dir, () => depsRef) : undefined
  depsRef = {
    sessions,
    history: new ProjectHistory(dir),
    client,
    chatId: () => 'bus',
    chunkLimit: 2000,
    chunkMode: 'length',
    replyToMode: 'first',
    busChannelId: 'bus',
    swarmConfig: opts.swarmConfig,
    swarmJournal,
    coordinator,
  }
  const handlers = createWsHandlers(depsRef)

  function connect(frame: Record<string, unknown>): Peer {
    const frames: Record<string, unknown>[] = []
    const ws: WsLike = {
      data: { sessionName: null, sendCallback: null },
      send(raw: string) { frames.push(JSON.parse(raw)) },
      close() { handlers.close(ws) },
    }
    const peer: Peer = {
      ws,
      frames,
      send(f: object) { handlers.message(ws, JSON.stringify(f)) },
      close() { handlers.close(ws) },
    }
    peer.send({ type: 'register', projectPath: '/Users/mickg10/src', ...frame })
    return peer
  }

  return { deps: depsRef, leases, sessions, connect }
}

describe('Fix 1: bus_sessions renders (master, term N)', () => {
  test('formatBusSessionLine renders (master, term N) for elected master only', () => {
    expect(formatBusSessionLine({
      name: 'claude@mac:test1/src',
      projectPath: '/Users/mickg10/src',
      swarm: 'test1',
      master: true,
      term: 1,
    }, 'claude@mac:test1/src')).toBe('- claude@mac:test1/src  (you)  [/Users/mickg10/src]  (swarm: test1)  (master, term 1)')

    expect(formatBusSessionLine({
      name: 'claude@nas642:test1/src',
      projectPath: '/src',
      swarm: 'test1',
      master: false,
      term: 1,
    }, 'claude@mac:test1/src')).toBe('- claude@nas642:test1/src  [/src]  (swarm: test1)')

    expect(formatBusSessionLine({
      name: 'claude@mac:src',
      projectPath: '/Users/mickg10/src',
    }, 'other')).toBe('- claude@mac:src  [/Users/mickg10/src]')
  })

  test('end-to-end listSessions -> formatBusSessionLine shows (master, term N) on live master', () => {
    const dir = tempDir()
    const cfg = SwarmConfig.fromObject({
      swarms: {
        test1: {
          candidates: [
            { alias: 'claude@mac:test1/src', priority: 1 },
            { alias: 'claude@nas642:test1/src', priority: 2 },
          ],
        },
      },
    })
    const r = makeRouter(dir, { swarmConfig: cfg, withCoordinator: true })
    const m1 = r.connect({ name: 'claude@mac:src', generated: true, swarm: 'test1', agent: 'claude', host: 'mac', instanceId: 'p1', role: 'master' })
    const m2 = r.connect({ name: 'claude@nas642:src', generated: true, swarm: 'test1', agent: 'claude', host: 'nas642', instanceId: 'p2', role: 'master' })
    expect(m1.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@mac:test1/src', swarm: 'test1' })
    expect(m2.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@nas642:test1/src', swarm: 'test1' })

    m1.send({ type: 'listSessions', requestId: 'ls-1' })
    const res = m1.frames.find(f => f.requestId === 'ls-1')
    expect(res?.success).toBe(true)
    const rows = JSON.parse(String(res!.data)) as Array<{ name: string; projectPath: string; swarm?: string; master?: boolean; term?: number }>
    const rendered = rows.map(row => formatBusSessionLine(row, 'claude@mac:test1/src'))
    expect(rendered).toContain('- claude@mac:test1/src  (you)  [/Users/mickg10/src]  (swarm: test1)  (master, term 1)')
    expect(rendered).toContain('- claude@nas642:test1/src  [/Users/mickg10/src]  (swarm: test1)')
  })
})

describe('Fix 2: config-gated restart lease reclaim on (host, tmuxSocket, %pane, agent)', () => {
  test('NameLeases enforces /^%\\d+$/ pane IDs + socket path, persists fields, and gates reclaim on allowPaneReclaim', () => {
    const dir = tempDir()
    let clock = 1_000_000
    const leases = NameLeases.inStateDir(dir, 600_000, () => clock)
    leases.touch('claude@mac:test1/src', 'pid-1', 'mac', '%42', 'claude', SOCK_A)
    // Symbolic pane targets and non-absolute sockets are ignored and never stored
    leases.touch('codex@mac:test1/src', 'pid-sym', 'mac', '=test1:=codex', 'codex', 'relative/sock')
    expect(leases.get('codex@mac:test1/src')?.wakePane).toBeUndefined()
    expect(leases.get('codex@mac:test1/src')?.tmuxSocket).toBeUndefined()

    // Reload from disk preserves host, tmuxSocket, %N wakePane, agent
    const reloaded = NameLeases.inStateDir(dir, 600_000, () => clock)
    expect(reloaded.get('claude@mac:test1/src')).toEqual({
      instanceId: 'pid-1', host: 'mac', wakePane: '%42', tmuxSocket: SOCK_A, agent: 'claude', lastSeen: clock,
    })

    // Disabled (no-config): different instanceId is still held
    expect(reloaded.heldByAnother('claude@mac:test1/src', 'pid-2', 'mac', false)).toBe(true)
    expect(reloaded.heldByAnother('claude@mac:test1/src', 'pid-2', 'mac', true, {
      allowPaneReclaim: false, wakePane: '%42', tmuxSocket: SOCK_A, agent: 'claude',
    })).toBe(true)

    // Enabled (config present): exact (host, tmuxSocket, %N wakePane, agent) reclaims
    expect(reloaded.heldByAnother('claude@mac:test1/src', 'pid-2', 'mac', true, {
      allowPaneReclaim: true, wakePane: '%42', tmuxSocket: SOCK_A, agent: 'claude',
    })).toBe(false)

    // Any mismatch (different socket, pane, agent, host, or missing socket/pane/instanceId) blocks
    expect(reloaded.heldByAnother('claude@mac:test1/src', 'pid-2', 'mac', true, { allowPaneReclaim: true, wakePane: '%42', tmuxSocket: SOCK_B, agent: 'claude' })).toBe(true)
    expect(reloaded.heldByAnother('claude@mac:test1/src', 'pid-2', 'mac', true, { allowPaneReclaim: true, wakePane: '%42', tmuxSocket: undefined, agent: 'claude' })).toBe(true)
    expect(reloaded.heldByAnother('claude@mac:test1/src', 'pid-2', 'mac', true, { allowPaneReclaim: true, wakePane: '%99', tmuxSocket: SOCK_A, agent: 'claude' })).toBe(true)
    expect(reloaded.heldByAnother('claude@mac:test1/src', 'pid-2', 'mac', true, { allowPaneReclaim: true, wakePane: '=test1:=claude', tmuxSocket: SOCK_A, agent: 'claude' })).toBe(true)
    expect(reloaded.heldByAnother('claude@mac:test1/src', 'pid-2', 'mac', true, { allowPaneReclaim: true, wakePane: '%42', tmuxSocket: SOCK_A, agent: 'codex' })).toBe(true)
    expect(reloaded.heldByAnother('claude@mac:test1/src', 'pid-2', 'nas642', true, { allowPaneReclaim: true, wakePane: '%42', tmuxSocket: SOCK_A, agent: 'claude' })).toBe(true)
    expect(reloaded.heldByAnother('claude@mac:test1/src', 'pid-2', 'mac', true, { allowPaneReclaim: true, wakePane: undefined, tmuxSocket: SOCK_A, agent: 'claude' })).toBe(true)
    expect(reloaded.heldByAnother('claude@mac:test1/src', undefined, 'mac', true, { allowPaneReclaim: true, wakePane: '%42', tmuxSocket: SOCK_A, agent: 'claude' })).toBe(true)
  })

  test('with config: same (socket, %pane) reclaims; different tmux socket with same %pane, kill-window (%43 -> %44), and symbolic names do NOT reclaim', () => {
    const dir = tempDir()
    const cfg = SwarmConfig.fromObject({
      swarms: {
        test1: {
          candidates: [{ alias: 'claude@nas642:test1/src', priority: 1 }],
        },
      },
    })
    const r = makeRouter(dir, { swarmConfig: cfg, withCoordinator: true })

    // 1. Candidate connects on nas642 server A (%43), refreshLeases preserves socket+pane+agent, then disconnects
    const c1 = r.connect({
      name: 'claude@nas642:src', generated: true, swarm: 'test1',
      agent: 'claude', host: 'nas642', instanceId: 'pid-1', wakePane: '%43', tmuxSocket: SOCK_A, role: 'master',
    })
    expect(c1.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@nas642:test1/src', swarm: 'test1' })
    r.sessions.refreshLeases()
    expect(r.leases.get('claude@nas642:test1/src')).toMatchObject({ host: 'nas642', tmuxSocket: SOCK_A, wakePane: '%43', agent: 'claude' })

    // While c1 is still LIVE, even same host+socket+%43+kind cannot steal it
    const whileLive = r.connect({
      name: 'claude@nas642:src', generated: true, swarm: 'test1',
      agent: 'claude', host: 'nas642', instanceId: 'pid-live-clash', wakePane: '%43', tmuxSocket: SOCK_A, role: 'master',
    })
    expect(whileLive.frames.at(-1)).toEqual({ type: 'error', message: 'register rejected: protected_alias' })

    c1.close()

    // Different tmux server socket on the same host handing out the SAME %43 MUST NOT reclaim!
    const otherSocket = r.connect({
      name: 'claude@nas642:src', generated: true, swarm: 'test1',
      agent: 'claude', host: 'nas642', instanceId: 'pid-other-sock', wakePane: '%43', tmuxSocket: SOCK_B, role: 'master',
    })
    expect(otherSocket.frames.at(-1)).toEqual({ type: 'error', message: 'register rejected: protected_alias' })

    // kill-window + new-window changes pane ID (%43 -> %44) on same socket: MUST NOT reclaim!
    const recreatedWindow = r.connect({
      name: 'claude@nas642:src', generated: true, swarm: 'test1',
      agent: 'claude', host: 'nas642', instanceId: 'pid-new-win', wakePane: '%44', tmuxSocket: SOCK_A, role: 'master',
    })
    expect(recreatedWindow.frames.at(-1)).toEqual({ type: 'error', message: 'register rejected: protected_alias' })

    // Different kind in same socket+%43 cannot reclaim
    const wrongKind = r.connect({
      name: 'claude@nas642:test1/src', swarm: 'test1',
      agent: 'codex', host: 'nas642', instanceId: 'pid-wrong-kind', wakePane: '%43', tmuxSocket: SOCK_A, role: 'master',
    })
    expect(wrongKind.frames.at(-1)).toEqual({ type: 'error', message: 'register rejected: protected_alias' })

    // Restart in SAME (host, socket A, %43, claude) with NEW instanceId reclaims exact name AND keeps candidacy
    const c2 = r.connect({
      name: 'claude@nas642:src', generated: true, swarm: 'test1',
      agent: 'claude', host: 'nas642', instanceId: 'pid-2', wakePane: '%43', tmuxSocket: SOCK_A, role: 'master',
    })
    const reg2 = c2.frames.at(-1)!
    expect(reg2).toMatchObject({ type: 'registered', name: 'claude@nas642:test1/src', swarm: 'test1' })
    expect(reg2.warning).toBeUndefined()
    expect(r.leases.get('claude@nas642:test1/src')?.instanceId).toBe('pid-2')

    // 2. Normal seats across two tmux sockets with identical %50 pane IDs stay isolated
    const wA1 = r.connect({ name: 'codex@nas642:src', generated: true, swarm: 'test1', agent: 'codex', host: 'nas642', instanceId: 'wa-1', wakePane: '%50', tmuxSocket: SOCK_A })
    expect(wA1.frames.at(-1)).toMatchObject({ type: 'registered', name: 'codex@nas642:test1/src' })
    wA1.close()
    // Different tmux socket B with same %50 gets -2 instead of stealing socket A's lease
    const wB1 = r.connect({ name: 'codex@nas642:src', generated: true, swarm: 'test1', agent: 'codex', host: 'nas642', instanceId: 'wb-1', wakePane: '%50', tmuxSocket: SOCK_B })
    expect(wB1.frames.at(-1)).toMatchObject({ type: 'registered', name: 'codex@nas642:test1/src-2' })
    // Even while wB1 is LIVE on socket B (%50), wA2 on socket A (%50) reclaims socket A's lease cleanly!
    const wA2 = r.connect({ name: 'codex@nas642:src', generated: true, swarm: 'test1', agent: 'codex', host: 'nas642', instanceId: 'wa-2', wakePane: '%50', tmuxSocket: SOCK_A })
    expect(wA2.frames.at(-1)).toMatchObject({ type: 'registered', name: 'codex@nas642:test1/src' })

    // Symbolic '=test1:=grok' is rejected (cannot reclaim)
    const sym1 = r.connect({ name: 'grok@nas642:src', generated: true, swarm: 'test1', agent: 'grok', host: 'nas642', instanceId: 'g-1', wakePane: '=test1:=grok', tmuxSocket: SOCK_A })
    expect(sym1.frames.at(-1)).toMatchObject({ type: 'registered', name: 'grok@nas642:test1/src' })
    expect(r.leases.get('grok@nas642:test1/src')?.wakePane).toBeUndefined()
    sym1.close()
    const sym2 = r.connect({ name: 'grok@nas642:src', generated: true, swarm: 'test1', agent: 'grok', host: 'nas642', instanceId: 'g-2', wakePane: '=test1:=grok', tmuxSocket: SOCK_A })
    expect(sym2.frames.at(-1)).toMatchObject({ type: 'registered', name: 'grok@nas642:test1/src-2' })
  })

  test('same-instance merge updates slot socket/pane/agent; live occupancy blocks unrelated reclaim on same socket except opencode ${parent}-* siblings', () => {
    const dir = tempDir()
    const cfg = SwarmConfig.fromObject({
      swarms: { test1: {} },
    })
    const r = makeRouter(dir, { swarmConfig: cfg })

    // 1. Same-instance merge updates slot.wakePane, slot.tmuxSocket & slot.agent
    const sFirst = r.connect({ name: 'claude@mac:merge', swarm: 'test1', host: 'mac', instanceId: 'm-1' })
    expect(sFirst.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@mac:merge' })
    expect(r.leases.get('claude@mac:merge')?.wakePane).toBeUndefined()
    const sSibling = r.connect({ name: 'claude@mac:merge', swarm: 'test1', host: 'mac', instanceId: 'm-1', wakePane: '%60', tmuxSocket: SOCK_A, agent: 'claude' })
    expect(sSibling.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@mac:merge' })
    r.sessions.refreshLeases()
    expect(r.leases.get('claude@mac:merge')).toMatchObject({ wakePane: '%60', tmuxSocket: SOCK_A, agent: 'claude' })
    r.sessions.deregisterSession('claude@mac:merge')
    expect(r.leases.get('claude@mac:merge')).toMatchObject({ wakePane: '%60', tmuxSocket: SOCK_A, agent: 'claude' })

    // 2. Unrelated live occupant on SAME (mac, SOCK_A, %60, claude) blocks reclaim
    const liveOccupant = r.connect({ name: 'claude@mac:other', swarm: 'test1', host: 'mac', instanceId: 'unrelated-live', wakePane: '%60', tmuxSocket: SOCK_A, agent: 'claude' })
    expect(liveOccupant.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@mac:other' })
    const blockedReclaim = r.connect({ name: 'claude@mac:merge', swarm: 'test1', host: 'mac', instanceId: 'm-2', wakePane: '%60', tmuxSocket: SOCK_A, agent: 'claude' })
    expect(blockedReclaim.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@mac:merge-2' })
    blockedReclaim.close()
    liveOccupant.close()
    const allowedReclaim = r.connect({ name: 'claude@mac:merge', swarm: 'test1', host: 'mac', instanceId: 'm-3', wakePane: '%60', tmuxSocket: SOCK_A, agent: 'claude' })
    expect(allowedReclaim.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@mac:merge' })

    // 3. opencode ${parent}-* siblings sharing one (socket, %70) are excluded from live-occupancy refusal
    const ocA = r.connect({ name: 'opencode@mac:ws-a', swarm: 'test1', host: 'mac', instanceId: '1234-5001', wakePane: '%70', tmuxSocket: SOCK_A, agent: 'opencode' })
    const ocB = r.connect({ name: 'opencode@mac:ws-b', swarm: 'test1', host: 'mac', instanceId: '1234-5002', wakePane: '%70', tmuxSocket: SOCK_A, agent: 'opencode' })
    expect(ocA.frames.at(-1)).toMatchObject({ type: 'registered', name: 'opencode@mac:ws-a' })
    expect(ocB.frames.at(-1)).toMatchObject({ type: 'registered', name: 'opencode@mac:ws-b' })
    ocB.close()
    const ocForeign = r.connect({ name: 'opencode@mac:ws-b', swarm: 'test1', host: 'mac', instanceId: '9999-6001', wakePane: '%70', tmuxSocket: SOCK_A, agent: 'opencode' })
    expect(ocForeign.frames.at(-1)).toMatchObject({ type: 'registered', name: 'opencode@mac:ws-b-2' })
    ocForeign.close()
    const ocSiblingReclaim = r.connect({ name: 'opencode@mac:ws-b', swarm: 'test1', host: 'mac', instanceId: '1234-5003', wakePane: '%70', tmuxSocket: SOCK_A, agent: 'opencode' })
    expect(ocSiblingReclaim.frames.at(-1)).toMatchObject({ type: 'registered', name: 'opencode@mac:ws-b' })
  })

  test('without config (no-config mode): same (host, socket, %pane, agent) restart does NOT reclaim and still gets -2', () => {
    const dir = tempDir()
    const r = makeRouter(dir, { swarmConfig: SwarmConfig.absent() })

    const s1 = r.connect({ name: 'claude@mac:src', agent: 'claude', host: 'mac', instanceId: 'pid-1', wakePane: '%42', tmuxSocket: SOCK_A })
    expect(s1.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@mac:src' })
    s1.close()

    const s2 = r.connect({ name: 'claude@mac:src', agent: 'claude', host: 'mac', instanceId: 'pid-2', wakePane: '%42', tmuxSocket: SOCK_A })
    expect(s2.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@mac:src-2' })
  })

  test('plugin helpers parse #{socket_path}, fall back to $TMUX field 1 only when ancestor pane matched, and validate frame fields', () => {
    // 4-column list-panes output captures #{socket_path}
    const panes4 = parseTmuxPanes(`1001 %42 @1 ${SOCK_A}\n2002 %42 @2 ${SOCK_B}\n`)
    expect(panes4.get('1001')).toEqual({ paneId: '%42', windowId: '@1', socketPath: SOCK_A })
    expect(panes4.get('2002')).toEqual({ paneId: '%42', windowId: '@2', socketPath: SOCK_B })

    // detectSwarmAndPaneSync returns socketPath from #{socket_path}
    const d1 = detectSwarmAndPaneSync({
      tmuxBin: 'tmux', startPid: '200', prevPane: undefined, prevRawSwarm: undefined, envSwarm: undefined,
      envTmux: `${SOCK_B},999,0`,
      exec: (cmd, args) => {
        if (cmd === 'tmux' && args[0] === 'list-panes') return `100 %42 @1 ${SOCK_A}\n`
        if (cmd === 'ps') return '200 100\n100 1\n'
        return '@1:$1::test1\n'
      },
    })
    expect(d1).toEqual({ ok: true, pane: { paneId: '%42', windowId: '@1', socketPath: SOCK_A }, rawSwarm: 'test1' })

    // Falls back to $TMUX field 1 ONLY when ancestor walk matched and #{socket_path} was absent
    const d2 = detectSwarmAndPaneSync({
      tmuxBin: 'tmux', startPid: '200', prevPane: undefined, prevRawSwarm: undefined, envSwarm: undefined,
      envTmux: `${SOCK_B},999,0`,
      exec: (cmd, args) => {
        if (cmd === 'tmux' && args[0] === 'list-panes') return '100 %42 @1\n'
        if (cmd === 'ps') return '200 100\n100 1\n'
        return '@1:$1::test1\n'
      },
    })
    expect(d2).toEqual({ ok: true, pane: { paneId: '%42', windowId: '@1', socketPath: SOCK_B }, rawSwarm: 'test1' })

    // Non-tmux process inheriting $TMUX gets pane: undefined (never leaks $TMUX)
    const d3 = detectSwarmAndPaneSync({
      tmuxBin: 'tmux', startPid: '999', prevPane: undefined, prevRawSwarm: undefined, envSwarm: undefined,
      envTmux: `${SOCK_A},123,0`,
      exec: (cmd, args) => {
        if (cmd === 'tmux' && args[0] === 'list-panes') return `100 %42 @1 ${SOCK_A}\n`
        if (cmd === 'ps') return '999 1\n'
        return '@1:$1::test1\n'
      },
    })
    expect(d3.pane).toBeUndefined()
    expect(registerWakePane(d3.pane)).toBeUndefined()
    expect(registerWakeSocket(d3.pane)).toBeUndefined()

    expect(registerWakePane({ paneId: '%42', windowId: '@1', socketPath: SOCK_A })).toBe('%42')
    expect(registerWakeSocket({ paneId: '%42', windowId: '@1', socketPath: SOCK_A })).toBe(SOCK_A)
    expect(registerWakeSocket({ paneId: '=bad', windowId: '@1', socketPath: SOCK_A })).toBeUndefined()
    expect(registerWakeSocket({ paneId: '%42', windowId: '@1', socketPath: 'relative/sock' })).toBeUndefined()

    const withBoth = JSON.parse(buildRegisterFrame({
      name: 'claude@mac:src', projectPath: '/src', instanceId: 'p1', agent: 'claude', mode: 'push', wakePane: '%42', tmuxSocket: SOCK_A,
    })) as Record<string, unknown>
    expect(withBoth.wakePane).toBe('%42')
    expect(withBoth.tmuxSocket).toBe(SOCK_A)

    const withSymbolic = JSON.parse(buildRegisterFrame({
      name: 'codex@mac:src', projectPath: '/src', instanceId: 'p1', agent: 'codex', mode: 'push', wakePane: '=test1:=codex', tmuxSocket: SOCK_A,
    })) as Record<string, unknown>
    expect('wakePane' in withSymbolic).toBe(false)
    expect('tmuxSocket' in withSymbolic).toBe(false)
  })
})
