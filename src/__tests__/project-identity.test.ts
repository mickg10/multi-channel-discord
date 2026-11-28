import { expect, test } from 'bun:test'
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'
import { mkdirSync, mkdtempSync, readFileSync, readdirSync, realpathSync, rmSync, symlinkSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { projectIdentityFor } from '../project-identity.js'
import { ProjectHistory, SessionManager } from '../sessions.js'
import { createWsHandlers, type WsData, type WsDeps } from '../ws.js'

const globalName = 'opencode@mac:ops'
const globalPane = '0:1.1'
const projectName = 'opencode@mac:bbq'
const projectPane = '0:7.2'
const pinned = 'opencode-mac-bbq'

function createFixture() {
  const dir = mkdtempSync(join(tmpdir(), 'mcd-project-identity-'))
  const configDir = join(dir, '.config')
  const opencodeDir = join(configDir, 'opencode')
  const bbq = join(dir, 'bbq')
  const other = join(dir, 'other')
  const stateDir = join(dir, 'state')
  mkdirSync(opencodeDir, { recursive: true })
  mkdirSync(bbq)
  mkdirSync(other)
  writeFileSync(join(opencodeDir, 'opencode.json'), JSON.stringify({
    mcp: { discord: { environment: { DISCORD_SESSION_NAME: globalName, DISCORD_WAKE_PANE: globalPane } } },
  }))
  return { dir, configDir, bbq, other, stateDir }
}

test('only allowlisted agents load project identities and a symlink shares its workspace identity', () => {
  const f = createFixture()
  try {
    const env = { HOME: f.dir, XDG_CONFIG_HOME: f.configDir, DISCORD_SESSION_NAME: globalName, DISCORD_WAKE_PANE: globalPane }
    const alias = join(f.dir, 'bbq-link')
    symlinkSync(f.bbq, alias, 'dir')
    const original = projectIdentityFor('opencode', f.bbq, f.stateDir, env)!
    original.save({ name: projectName, wakePane: projectPane })
    const saved = projectIdentityFor('opencode', alias, f.stateDir, env)
    expect(saved?.key).toBe(original.key)
    expect(saved?.source).toBe('saved')
    expect(saved?.identity).toEqual({ name: projectName, wakePane: projectPane, instanceId: undefined })
    expect(projectIdentityFor('opencode', f.other, f.stateDir, env)?.source).toBe('default')
    for (const agent of ['claude', 'codex', 'agy']) expect(projectIdentityFor(agent, alias, f.stateDir, env)).toBeUndefined()
  } finally {
    rmSync(f.dir, { recursive: true, force: true })
  }
})

test('OpenCode restores workspace name, wake target, and pin after global-env startup', async () => {
  const f = createFixture()
  const sessions = new SessionManager()
  const handlers = createWsHandlers({
    sessions, history: new ProjectHistory(f.stateDir),
    client: {} as WsDeps['client'], busChannelId: 'bus', chatId: () => null,
    chunkLimit: 2000, chunkMode: 'length', replyToMode: 'first',
  })
  const registrations: Array<{ name: string; instanceId: string; projectPath: string; takeover?: boolean }> = []
  const server = Bun.serve<WsData>({
    hostname: '127.0.0.1', port: 0,
    fetch(request, server) {
      if (server.upgrade(request, { data: { sessionName: null, sendCallback: null } })) return
      return new Response(null, { status: 400 })
    },
    websocket: {
      open(ws) { handlers.open(ws) },
      message(ws, raw) {
        handlers.message(ws, raw)
        const frame = JSON.parse(String(raw))
        if (frame.type === 'register' && ws.data.sessionName) registrations.push({ ...frame, name: ws.data.sessionName })
      },
      close(ws) { handlers.close(ws) },
    },
  })

  const clients: Client[] = []
  let supervisorId = 0
  async function launch(workspace: string, name: string, pane: string, instanceId?: string) {
    const client = new Client({ name: 'project-identity-fixture', version: '1' })
    clients.push(client)
    const root = resolve(import.meta.dir, '../..')
    const transport = new StdioClientTransport({
      command: process.execPath, args: [join(root, 'src/plugin.ts')], cwd: root, stderr: 'pipe',
      env: {
        HOME: f.dir, XDG_CONFIG_HOME: f.configDir, DISCORD_STATE_DIR: f.stateDir,
        DISCORD_ROUTER_URL: `ws://127.0.0.1:${server.port}`,
        DISCORD_AGENT: 'opencode', DISCORD_HOST_LABEL: 'mac',
        DISCORD_SUPERVISOR_PID: String(++supervisorId), DISCORD_SUPERVISOR_CWD: workspace,
        DISCORD_SESSION_NAME: name, DISCORD_WAKE: 'tmux', DISCORD_WAKE_PANE: pane,
        ...(instanceId && { DISCORD_INSTANCE_ID: instanceId }),
      },
    })
    let stderr = ''
    transport.stderr?.on('data', data => { stderr += String(data) })
    const before = registrations.length
    await client.connect(transport)
    await until(() => registrations.length > before && stderr.includes('tmux wake'))
    return { client, registration: registrations[before]!, stderr: () => stderr }
  }

  try {
    const explicit = await launch(f.bbq, projectName, projectPane, pinned)
    expect(explicit.registration).toMatchObject({ name: projectName, instanceId: pinned, projectPath: f.bbq })
    expect(explicit.stderr()).toContain('tmux wake -> pane ' + projectPane)
    const identityDir = join(f.stateDir, 'project-identities')
    await until(() => {
      try { return readdirSync(identityDir).some(file => file.endsWith('.json')) } catch { return false }
    })
    const files = readdirSync(identityDir).filter(file => file.endsWith('.json'))
    const identityFile = join(identityDir, files[0]!)
    expect(JSON.parse(readFileSync(identityFile, 'utf8'))).toEqual({ name: projectName, wakePane: projectPane, instanceId: pinned })
    await explicit.client.close()
    await until(() => !sessions.getSessions().some(s => s.name === projectName))

    const restored = await launch(f.bbq, globalName, globalPane)
    expect(restored.registration).toMatchObject({ name: projectName, instanceId: pinned, takeover: false })
    expect(restored.stderr()).toContain('tmux wake -> pane ' + projectPane)
    expect(restored.stderr().match(/restored saved project identity/g)).toHaveLength(1)

    const other = await launch(f.other, globalName, globalPane)
    expect(other.registration.name).toBe(globalName)
    expect(other.stderr()).toContain('tmux wake -> pane ' + globalPane)
    expect(other.stderr()).not.toContain('restored saved project identity')
    expect(readdirSync(identityDir).filter(file => file.endsWith('.json'))).toHaveLength(1)

    const renamed = 'opencode@mac:bbq-renamed'
    const response = await restored.client.callTool({ name: 'bus_rename', arguments: { name: renamed } })
    expect(response.content).toEqual([{ type: 'text', text: renamed }])
    await restored.client.close()
    await until(() => !sessions.getSessions().some(s => s.name === renamed))
    const afterRename = await launch(f.bbq, globalName, globalPane)
    expect(afterRename.registration).toMatchObject({ name: renamed, instanceId: pinned })
    expect(afterRename.stderr()).toContain('tmux wake -> pane ' + projectPane)
    await afterRename.client.close()
    await until(() => !sessions.getSessions().some(s => s.name === renamed))

    const override = 'opencode@mac:bbq-new'
    const movedPane = '0:8.1'
    const updated = await launch(f.bbq, override, movedPane)
    expect(updated.registration.name).toBe(override)
    expect(realpathSync(updated.registration.projectPath)).toBe(realpathSync(f.bbq))
    expect(updated.registration.instanceId).not.toBe(pinned)
    expect(updated.stderr()).toContain('tmux wake -> pane ' + movedPane)
    await until(() => JSON.parse(readFileSync(identityFile, 'utf8')).name === override)
    expect(JSON.parse(readFileSync(identityFile, 'utf8'))).toEqual({ name: override, wakePane: movedPane })
    await updated.client.close()
    await until(() => !sessions.getSessions().some(s => s.name === override))

    const unpinned = await launch(f.bbq, globalName, globalPane)
    expect(unpinned.registration).toMatchObject({ name: override, takeover: false, reclaimOnly: true })
    expect(unpinned.registration.instanceId).not.toBe(updated.registration.instanceId)
    expect(unpinned.stderr()).toContain('tmux wake -> pane ' + movedPane)
  } finally {
    await Promise.allSettled(clients.map(client => client.close()))
    await server.stop(true)
    rmSync(f.dir, { recursive: true, force: true })
  }
})

async function until(predicate: () => boolean) {
  const until = Date.now() + 2000
  while (!predicate()) {
    if (Date.now() >= until) throw new Error('timed out waiting for the OpenCode fixture')
    await Bun.sleep(10)
  }
}
