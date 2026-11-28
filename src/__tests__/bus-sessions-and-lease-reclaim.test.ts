import { afterAll, describe, expect, test } from 'bun:test'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { NameLeases } from '../name-leases.js'
import { buildRegisterFrame, formatBusSessionLine, registerWakePane } from '../plugin.js'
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

describe('Fix 2: config-gated restart lease reclaim on same host, %N wakePane, and agent kind', () => {
  test('NameLeases enforces /^%\\d+$/ pane IDs, persists wakePane/agent, and gates reclaim on allowPaneReclaim', () => {
    const dir = tempDir()
    let clock = 1_000_000
    const leases = NameLeases.inStateDir(dir, 600_000, () => clock)
    leases.touch('claude@mac:test1/src', 'pid-1', 'mac', '%42', 'claude')
    // Symbolic pane targets are ignored and never stored
    leases.touch('codex@mac:test1/src', 'pid-sym', 'mac', '=test1:=codex', 'codex')
    expect(leases.get('codex@mac:test1/src')?.wakePane).toBeUndefined()

    // Reload from disk preserves host, %N wakePane, agent
    const reloaded = NameLeases.inStateDir(dir, 600_000, () => clock)
    expect(reloaded.get('claude@mac:test1/src')).toEqual({
      instanceId: 'pid-1', host: 'mac', wakePane: '%42', agent: 'claude', lastSeen: clock,
    })

    // Disabled (no-config): different instanceId is still held
    expect(reloaded.heldByAnother('claude@mac:test1/src', 'pid-2', 'mac', false)).toBe(true)
    expect(reloaded.heldByAnother('claude@mac:test1/src', 'pid-2', 'mac', true, { allowPaneReclaim: false, wakePane: '%42', agent: 'claude' })).toBe(true)

    // Enabled (config present): same (host, %N wakePane, agent) reclaims
    expect(reloaded.heldByAnother('claude@mac:test1/src', 'pid-2', 'mac', true, { allowPaneReclaim: true, wakePane: '%42', agent: 'claude' })).toBe(false)

    // Any mismatch, symbolic pane, or missing field still blocks
    expect(reloaded.heldByAnother('claude@mac:test1/src', 'pid-2', 'mac', true, { allowPaneReclaim: true, wakePane: '%99', agent: 'claude' })).toBe(true)
    expect(reloaded.heldByAnother('claude@mac:test1/src', 'pid-2', 'mac', true, { allowPaneReclaim: true, wakePane: '=test1:=claude', agent: 'claude' })).toBe(true)
    expect(reloaded.heldByAnother('claude@mac:test1/src', 'pid-2', 'mac', true, { allowPaneReclaim: true, wakePane: '%42', agent: 'codex' })).toBe(true)
    expect(reloaded.heldByAnother('claude@mac:test1/src', 'pid-2', 'nas642', true, { allowPaneReclaim: true, wakePane: '%42', agent: 'claude' })).toBe(true)
    expect(reloaded.heldByAnother('claude@mac:test1/src', 'pid-2', 'mac', true, { allowPaneReclaim: true, wakePane: undefined, agent: 'claude' })).toBe(true)
    expect(reloaded.heldByAnother('claude@mac:test1/src', undefined, 'mac', true, { allowPaneReclaim: true, wakePane: '%42', agent: 'claude' })).toBe(true)
  })

  test('with config: same %N pane reclaims; kill-window + new-window (%43 -> %44) and symbolic names do NOT reclaim', () => {
    const dir = tempDir()
    const cfg = SwarmConfig.fromObject({
      swarms: {
        test1: {
          candidates: [{ alias: 'claude@mac:test1/src', priority: 1 }],
        },
      },
    })
    const r = makeRouter(dir, { swarmConfig: cfg, withCoordinator: true })

    // 1. Candidate connects in %43, refreshLeases preserves wakePane+agent, then disconnects
    const c1 = r.connect({
      name: 'claude@mac:src', generated: true, swarm: 'test1',
      agent: 'claude', host: 'mac', instanceId: 'pid-1', wakePane: '%43', role: 'master',
    })
    expect(c1.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@mac:test1/src', swarm: 'test1' })
    r.sessions.refreshLeases()
    expect(r.leases.get('claude@mac:test1/src')).toMatchObject({ host: 'mac', wakePane: '%43', agent: 'claude' })

    // While c1 is still LIVE, even same host+%43+kind cannot steal it
    const whileLive = r.connect({
      name: 'claude@mac:src', generated: true, swarm: 'test1',
      agent: 'claude', host: 'mac', instanceId: 'pid-live-clash', wakePane: '%43', role: 'master',
    })
    expect(whileLive.frames.at(-1)).toEqual({ type: 'error', message: 'register rejected: protected_alias' })

    // c1 goes offline
    c1.close()

    // kill-window + new-window changes pane ID (%43 -> %44): MUST NOT reclaim!
    const recreatedWindow = r.connect({
      name: 'claude@mac:src', generated: true, swarm: 'test1',
      agent: 'claude', host: 'mac', instanceId: 'pid-new-win', wakePane: '%44', role: 'master',
    })
    expect(recreatedWindow.frames.at(-1)).toEqual({ type: 'error', message: 'register rejected: protected_alias' })

    // Different kind in %43 cannot reclaim
    const wrongKind = r.connect({
      name: 'claude@mac:test1/src', swarm: 'test1',
      agent: 'codex', host: 'mac', instanceId: 'pid-wrong-kind', wakePane: '%43', role: 'master',
    })
    expect(wrongKind.frames.at(-1)).toEqual({ type: 'error', message: 'register rejected: protected_alias' })

    // Restart in SAME pane (%43) with NEW instanceId reclaims exact name AND keeps candidacy (no warning!)
    const c2 = r.connect({
      name: 'claude@mac:src', generated: true, swarm: 'test1',
      agent: 'claude', host: 'mac', instanceId: 'pid-2', wakePane: '%43', role: 'master',
    })
    const reg2 = c2.frames.at(-1)!
    expect(reg2).toMatchObject({ type: 'registered', name: 'claude@mac:test1/src', swarm: 'test1' })
    expect(reg2.warning).toBeUndefined()
    expect(r.leases.get('claude@mac:test1/src')?.instanceId).toBe('pid-2')

    // 2. Normal seat: symbolic '=test1:=codex' is rejected (cannot reclaim); %50 -> %51 after kill-window+new-window gets -2; same %50 reclaims
    const sym1 = r.connect({ name: 'grok@mac:src', generated: true, swarm: 'test1', agent: 'grok', host: 'mac', instanceId: 'g-1', wakePane: '=test1:=grok' })
    expect(sym1.frames.at(-1)).toMatchObject({ type: 'registered', name: 'grok@mac:test1/src' })
    expect(r.leases.get('grok@mac:test1/src')?.wakePane).toBeUndefined()
    sym1.close()
    const sym2 = r.connect({ name: 'grok@mac:src', generated: true, swarm: 'test1', agent: 'grok', host: 'mac', instanceId: 'g-2', wakePane: '=test1:=grok' })
    expect(sym2.frames.at(-1)).toMatchObject({ type: 'registered', name: 'grok@mac:test1/src-2' })

    const w1 = r.connect({ name: 'codex@mac:src', generated: true, swarm: 'test1', agent: 'codex', host: 'mac', instanceId: 'w-1', wakePane: '%50' })
    expect(w1.frames.at(-1)).toMatchObject({ type: 'registered', name: 'codex@mac:test1/src' })
    w1.close()
    // After kill-window + new-window (%50 -> %51), restarted CLI gets -2 (does NOT match %50)
    const wNewWin = r.connect({ name: 'codex@mac:src', generated: true, swarm: 'test1', agent: 'codex', host: 'mac', instanceId: 'w-new', wakePane: '%51' })
    expect(wNewWin.frames.at(-1)).toMatchObject({ type: 'registered', name: 'codex@mac:test1/src-2' })
    // Same pane %50 reclaims cleanly
    const wSamePane = r.connect({ name: 'codex@mac:src', generated: true, swarm: 'test1', agent: 'codex', host: 'mac', instanceId: 'w-2', wakePane: '%50' })
    expect(wSamePane.frames.at(-1)).toMatchObject({ type: 'registered', name: 'codex@mac:test1/src' })
  })

  test('Blocker 3: same-instance merge updates slot wakePane/agent; live pane occupancy blocks unrelated reclaim except opencode ${parent}-* siblings', () => {
    const dir = tempDir()
    const cfg = SwarmConfig.fromObject({
      swarms: { test1: {} },
    })
    const r = makeRouter(dir, { swarmConfig: cfg })

    // 1. Same-instance merge updates slot.wakePane & slot.agent so refreshLeases() and deregisterSession() keep them
    const sFirst = r.connect({ name: 'claude@mac:merge', swarm: 'test1', host: 'mac', instanceId: 'm-1' })
    expect(sFirst.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@mac:merge' })
    expect(r.leases.get('claude@mac:merge')?.wakePane).toBeUndefined()
    // Second sibling MCP process from same instance provides verified wakePane & agent
    const sSibling = r.connect({ name: 'claude@mac:merge', swarm: 'test1', host: 'mac', instanceId: 'm-1', wakePane: '%60', agent: 'claude' })
    expect(sSibling.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@mac:merge' })
    r.sessions.refreshLeases()
    expect(r.leases.get('claude@mac:merge')).toMatchObject({ wakePane: '%60', agent: 'claude' })
    // Deregistering preserves updated wakePane & agent on lease
    r.sessions.deregisterSession('claude@mac:merge')
    expect(r.leases.get('claude@mac:merge')).toMatchObject({ wakePane: '%60', agent: 'claude' })

    // 2. If another UNRELATED live session occupies (mac, %60, claude), reclaim of claude@mac:merge is REFUSED
    const liveOccupant = r.connect({ name: 'claude@mac:other', swarm: 'test1', host: 'mac', instanceId: 'unrelated-live', wakePane: '%60', agent: 'claude' })
    expect(liveOccupant.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@mac:other' })
    const blockedReclaim = r.connect({ name: 'claude@mac:merge', swarm: 'test1', host: 'mac', instanceId: 'm-2', wakePane: '%60', agent: 'claude' })
    expect(blockedReclaim.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@mac:merge-2' })
    blockedReclaim.close()
    liveOccupant.close()
    // Once occupant is gone, reclaim succeeds
    const allowedReclaim = r.connect({ name: 'claude@mac:merge', swarm: 'test1', host: 'mac', instanceId: 'm-3', wakePane: '%60', agent: 'claude' })
    expect(allowedReclaim.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@mac:merge' })

    // 3. opencode ${parent}-* siblings sharing one pane %70 are excluded from live-occupancy refusal
    const ocA = r.connect({ name: 'opencode@mac:ws-a', swarm: 'test1', host: 'mac', instanceId: '1234-5001', wakePane: '%70', agent: 'opencode' })
    const ocB = r.connect({ name: 'opencode@mac:ws-b', swarm: 'test1', host: 'mac', instanceId: '1234-5002', wakePane: '%70', agent: 'opencode' })
    expect(ocA.frames.at(-1)).toMatchObject({ type: 'registered', name: 'opencode@mac:ws-a' })
    expect(ocB.frames.at(-1)).toMatchObject({ type: 'registered', name: 'opencode@mac:ws-b' })
    ocB.close()
    // Unrelated opencode parent (9999-*) is STILL refused while 1234-5001 is live in %70
    const ocForeign = r.connect({ name: 'opencode@mac:ws-b', swarm: 'test1', host: 'mac', instanceId: '9999-6001', wakePane: '%70', agent: 'opencode' })
    expect(ocForeign.frames.at(-1)).toMatchObject({ type: 'registered', name: 'opencode@mac:ws-b-2' })
    ocForeign.close()
    // Sibling from SAME parent (1234-5003) CAN reclaim ws-b while 1234-5001 is live in %70
    const ocSiblingReclaim = r.connect({ name: 'opencode@mac:ws-b', swarm: 'test1', host: 'mac', instanceId: '1234-5003', wakePane: '%70', agent: 'opencode' })
    expect(ocSiblingReclaim.frames.at(-1)).toMatchObject({ type: 'registered', name: 'opencode@mac:ws-b' })
  })

  test('without config (no-config mode): same host+%N pane+kind restart does NOT reclaim and still gets -2', () => {
    const dir = tempDir()
    const r = makeRouter(dir, { swarmConfig: SwarmConfig.absent() })

    const s1 = r.connect({ name: 'claude@mac:src', agent: 'claude', host: 'mac', instanceId: 'pid-1', wakePane: '%42' })
    expect(s1.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@mac:src' })
    s1.close()

    const s2 = r.connect({ name: 'claude@mac:src', agent: 'claude', host: 'mac', instanceId: 'pid-2', wakePane: '%42' })
    expect(s2.frames.at(-1)).toMatchObject({ type: 'registered', name: 'claude@mac:src-2' })
  })

  test('registerWakePane & buildRegisterFrame accept only verified ancestor-walk %N pane IDs and strip symbolic/env values', () => {
    expect(registerWakePane({ paneId: '%42', windowId: '@1' })).toBe('%42')
    expect(registerWakePane(undefined)).toBeUndefined()
    expect(registerWakePane({ paneId: '=test1:=codex', windowId: '@1' })).toBeUndefined()

    const withPane = JSON.parse(buildRegisterFrame({
      name: 'claude@mac:src', projectPath: '/src', instanceId: 'p1', agent: 'claude', mode: 'push', wakePane: '%42',
    })) as Record<string, unknown>
    expect(withPane.wakePane).toBe('%42')

    const withSymbolic = JSON.parse(buildRegisterFrame({
      name: 'codex@mac:src', projectPath: '/src', instanceId: 'p1', agent: 'codex', mode: 'push', wakePane: '=test1:=codex',
    })) as Record<string, unknown>
    expect('wakePane' in withSymbolic).toBe(false)

    const withoutPane = JSON.parse(buildRegisterFrame({
      name: 'claude@mac:src', projectPath: '/src', instanceId: 'p1', agent: 'claude', mode: 'push',
    })) as Record<string, unknown>
    expect('wakePane' in withoutPane).toBe(false)
  })
})
