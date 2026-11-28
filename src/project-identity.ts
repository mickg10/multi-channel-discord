import { createHash, randomUUID } from 'node:crypto'
import { mkdirSync, readFileSync, realpathSync, renameSync, rmSync, writeFileSync } from 'node:fs'
import { homedir } from 'node:os'
import { dirname, join } from 'node:path'
import { isBusAlias } from './bus-alias.js'

const sharedDaemonAgents = new Set(['opencode'])

export function usesProjectIdentity(agent: string): boolean {
  return sharedDaemonAgents.has(agent)
}

interface Identity {
  readonly name?: string
  readonly wakePane?: string
  readonly instanceId?: string
}

interface ProjectIdentity {
  readonly key: string
  readonly source: 'project-env' | 'saved' | 'default'
  readonly identity: Identity
  save(identity: Identity & { name: string }): void
}

function readJson(file: string): unknown {
  try { return JSON.parse(readFileSync(file, 'utf8')) } catch { return undefined }
}

function envIdentity(env: Record<string, unknown>): Identity {
  const value = (key: string) => typeof env[key] === 'string' && env[key] ? env[key] : undefined
  return {
    name: value('DISCORD_SESSION_NAME'),
    wakePane: value('DISCORD_WAKE_PANE'),
    instanceId: value('DISCORD_INSTANCE_ID'),
  }
}

function readGlobalIdentity(env: NodeJS.ProcessEnv): Identity | undefined {
  const base = env.XDG_CONFIG_HOME || join(env.HOME || homedir(), '.config')
  const config = readJson(join(base, 'opencode', 'opencode.json')) as {
    mcp?: { discord?: { environment?: Record<string, unknown> } }
  } | undefined
  const global = config?.mcp?.discord?.environment
  return global && typeof global === 'object' && !Array.isArray(global) ? envIdentity(global) : undefined
}

export function projectIdentityFor(agent: string, cwd: string, stateDir: string,
  env: NodeJS.ProcessEnv = process.env): ProjectIdentity | undefined {
  if (!usesProjectIdentity(agent)) return
  let projectPath: string
  try { projectPath = realpathSync(cwd) } catch { return }
  const key = createHash('sha256').update(JSON.stringify([agent, projectPath])).digest('hex')
  const file = join(stateDir, 'project-identities', key + '.json')
  const raw = readJson(file) as Identity | undefined
  const saved = isBusAlias(raw?.name) ? {
    name: raw.name,
    wakePane: typeof raw.wakePane === 'string' ? raw.wakePane : undefined,
    instanceId: typeof raw.instanceId === 'string' ? raw.instanceId : undefined,
  } : undefined
  const runtime = envIdentity(env)
  const global = readGlobalIdentity(env)
  const isProjectEnv = global && (Object.keys(runtime) as Array<keyof Identity>)
    .some(field => runtime[field] !== undefined && runtime[field] !== global[field])
  const source = isProjectEnv ? 'project-env' : saved && (!runtime.name || runtime.name === global?.name) ? 'saved' : 'default'

  return {
    key,
    source,
    identity: source === 'saved' ? saved! : runtime,
    save(identity) {
      const tmp = file + '.' + randomUUID()
      try {
        mkdirSync(dirname(file), { recursive: true, mode: 0o700 })
        writeFileSync(tmp, JSON.stringify(identity) + '\n', { flag: 'wx', mode: 0o600 })
        renameSync(tmp, file)
      } finally {
        rmSync(tmp, { force: true })
      }
    },
  }
}
