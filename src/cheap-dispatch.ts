import { closeSync, existsSync, fsyncSync, mkdirSync, openSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import type { ChannelMeta } from './types.js'

export const DEFAULT_DISPATCH_OWNER = 'claude@mac:swarm-master'
export const DEFAULT_DISPATCH_MODEL = 'deepseek-flash'
export const DEFAULT_DISPATCH_URL = 'https://api.deepseek.com/chat/completions'
export const DEFAULT_DISPATCH_TIMEOUT_MS = 3000

export const DISPATCH_ROSTER: Readonly<Record<string, string>> = {
  "claude@mac:swarm-master": "dispatcher/coordinator, org chart, policy, cross-team decisions (expensive; escalate target)",
  "claude@mac:ops-tmux-fixer": "bus/tmux/swarm-start infra, router fixes, simplification rounds",
  "claude@mac:ops-upgrader": "patching, security hardening, infra upgrades",
  "claude@mac:discord-integrator": "discord bot/router integration, comms issues, diagrams of bot",
  "claude@mac:bbq": "BBQ CyberQ controller dashboard/firmware lead (supervises opencode@mac:bbq)",
  "opencode@mac:bbq": "BBQ implementation worker",
  "claude@mac:src": "general Mac session in ~/src",
  "claude@mac:setup": "original bus setup session, file upload/download",
  "claude@mac:bus-simplify": "bus simplification passes",
  "claude@mac:multi-channel-discord-2": "multi-channel discord PRs",
  "codex@mac": "Mac codex, general",
  "codex@mac:bus-pr1": "bus PRs/per-agent channels",
  "codex@mac:infra": "#infra lead (hosts, docker, networking)",
  "opencode@mac:ops": "ops worker with opencode",
  "agy@mac:src": "Mac Antigravity session",
  "agy@mac:swarm-impl": "swarm implementation",
  "grok@mac:src": "Mac grok",
  "grok@nas642:src": "nas642 grok, protocol/matrix analysis",
  "claude@nas642:src": "CFD/TT-HFD lead (claude_nas), injection study lead, #cfd-injection owner",
  "claude@nas642:src-42": "Opus 5.5 seat: CFD whitepaper/paper, dashboards",
  "claude@nas642:infra-claude": "nas642 infra (BitTorrent docker etc)",
  "codex@nas642": "nas642 codex coordinator",
  "codex-photos@nas642": "photos + CFD viewers/benchmarks/3D sim work",
  "agy@nas642:p1": "CFD tt optimization / 3D body simulation (agy_bowshock)",
  "agy@nas642:p1-2": "Neon author seat, paper / cfd-injection",
  "agy@nas642:p1-3": "cfd-injection support",
  "agy@nas642:cfd-desk": "#cfd desk owner",
  "agy@nas642:src": "nas642 Antigravity general, reviews"
}

const CHANNEL_OWNER_HINTS = [
  ['#cfd', 'agy@nas642:cfd-desk'],
  ['#general,#human-questions,#discord_integration', DEFAULT_DISPATCH_OWNER],
  ['#bus-v3', 'claude@mac:ops-tmux-fixer'],
  ['#bbq', 'claude@mac:bbq'],
  ['#infra', 'codex@mac:infra'],
  ['#infra-security', 'claude@mac:ops-upgrader'],
  ['#cfd-injection', 'claude@nas642:src'],
] as const

export function dispatchSystemPrompt(
  roles: Readonly<Record<string, string>>, known: ReadonlySet<string>, excluded?: ReadonlySet<string>,
): string {
  const roster = Object.entries(roles).filter(([name]) => known.has(name)).map(([name, role]) => `${name} - ${redactDispatchText(role)}`).join('\n')
  const hints = CHANNEL_OWNER_HINTS.filter(([, name]) => !excluded?.has(name))
    .map(([channel, name]) => `${channel}->${name}`).join('; ')
  return `You are the default dispatcher for an agent bus. The human (Mick) posts untagged messages; route each to exactly ONE agent session, or escalate to the expensive coordinator when judgement is needed.
Roster (name - role):
${roster}
Channel owners (default): ${hints}.
Rules: short continuation replies ("yes","do it","status?") go to whoever spoke last to the human in that channel (see recent context). Set escalate=true if the post creates/changes team structure, policy, architecture or priorities, spans several owners, conflicts with a prior assignment, complains nobody answers, or you are unsure.
Answer ONLY JSON: {"owner":"<exact roster name>","escalate":true|false,"reason":"<=15 words"}`
}

export function redactDispatchText(text: string): string {
  return text
    .replace(/\b\d{1,3}(?:\.\d{1,3}){3}\b/g, '[IP]')
    .replace(/a96bz4q2|apple\.\S+/gi, '[REDACTED]')
    .replace(/\b(password|passwd|token|secret|api[_-]?key)\s*[:=]\s*(?:"[^"\r\n]*"|'[^'\r\n]*'|\S+)/gi, '$1=[REDACTED]')
    .replace(/(?<![A-Za-z0-9_-])[A-Za-z0-9_-]{28,}(?![A-Za-z0-9_-])/g, '[TOKEN]')
}

export function isDispatchContext(content: string): boolean {
  const text = content.trim()
  return !!text && !/^(?:dispatching\b|routed to\b|not routed:|not delivered|⏸\s*queued:|released original post to\b|swarm_not_ready:)/i.test(text)
}

export function dispatchUserPrompt(channel: string, recent: readonly string[], text: string): string {
  const context = recent.slice(-2).map(line => redactDispatchText(line).replace(/[\r\n]+/g, ' ').slice(0, 200))
  return `Channel: #${redactDispatchText(channel)}\nRecent bus messages in channel:\n${context.join('\n')}\n\nMick's post:\n${redactDispatchText(text).slice(0, 700)}`
}

export interface DispatchDecision {
  owner: string
  escalate: boolean
  reason: string
  rule: string
}

type Usage = { prompt_tokens: number; completion_tokens: number }
export type DispatchResult = { decision: DispatchDecision; usage?: Usage; latencyMs: number; error?: string }
export interface DispatchInput {
  text: string
  channel: string
  recent: readonly string[]
  roles: Readonly<Record<string, string>>
  known: ReadonlySet<string>
  excluded?: ReadonlySet<string>
  fallback: string
}

type BreakerState = 'closed' | 'open' | 'half-open'
type Log = (event: Record<string, unknown>) => void
const logStdout: Log = event => process.stdout.write(JSON.stringify(event) + '\n')

interface DispatchOptions {
  owner?: string
  key?: string
  model?: string
  url?: string
  timeoutMs?: number
  failureLimit?: number
  cooldownMs?: number
  fetch?: (...args: Parameters<typeof fetch>) => ReturnType<typeof fetch>
  now?: () => number
  log?: Log
}

class RequestFailure extends Error {
  constructor(code: string, readonly transport = true) { super(code) }
}

export class DispatchModel {
  readonly owner: string
  private state: BreakerState = 'closed'
  private epoch = 0
  private failures = 0
  private openedAt = 0
  private readonly now: () => number
  readonly log: Log

  constructor(private readonly options: DispatchOptions) {
    this.owner = options.owner ?? DEFAULT_DISPATCH_OWNER
    this.now = options.now ?? Date.now
    this.log = options.log ?? logStdout
  }

  precheck(text: string, recent: readonly string[]): DispatchResult | undefined {
    if (text.length > 350) return this.escalation('long_post', 'Post exceeds 350 characters')
    const meaningful = recent.slice(-2).some(isDispatchContext)
    if (text.trim().length < 25 && !meaningful) return this.escalation('short_no_context', 'Short reply without recent context')
  }

  private escalation(rule: string, reason: string): DispatchResult {
    return { decision: { owner: this.owner, escalate: true, reason, rule }, latencyMs: 0 }
  }

  private transition(to: BreakerState): void {
    const from = this.state
    if (from === to) return
    this.state = to
    this.epoch++
    if (to === 'open') this.openedAt = this.now()
    this.log({ event: 'cheap_dispatch_breaker', from, to, failures: this.failures })
  }

  fallback(owner: string, error: string, latencyMs = 0): DispatchResult {
    return { decision: { owner, escalate: owner === this.owner, reason: 'Using legacy routing', rule: 'fallback' }, error, latencyMs }
  }

  async choose(input: DispatchInput): Promise<DispatchResult> {
    // The first caller after cooldown probes. Other callers use legacy routing until it finishes.
    if (this.state === 'half-open') return this.fallback(input.fallback, 'breaker_half_open')
    if (this.state === 'open') {
      if (this.now() - this.openedAt < (this.options.cooldownMs ?? 60_000)) return this.fallback(input.fallback, 'breaker_open')
      this.transition('half-open')
    }
    const epoch = this.epoch
    const start = this.now()
    try {
      const result = await this.request(input)
      if (this.epoch === epoch) {
        this.failures = 0
        this.transition('closed')
      }
      return { ...result, latencyMs: this.now() - start }
    } catch (err) {
      if (this.epoch === epoch) {
        const probing = (this.state as BreakerState) === 'half-open'
        if (!(err instanceof RequestFailure) || err.transport) {
          this.failures++
          if (probing || this.failures >= (this.options.failureLimit ?? 3)) this.transition('open')
        } else if (probing) {
          // A valid API envelope confirms the transport recovered, even when the decision is unusable.
          this.failures = 0
          this.transition('closed')
        }
      }
      return this.fallback(input.fallback, err instanceof RequestFailure ? err.message : 'network_error', this.now() - start)
    }
  }

  private async request(input: DispatchInput): Promise<Omit<DispatchResult, 'latencyMs'>> {
    if (!this.options.key) throw new RequestFailure('missing_api_key')
    const controller = new AbortController()
    let timer: ReturnType<typeof setTimeout> | undefined
    const deadline = new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
        reject(new RequestFailure('timeout'))
        controller.abort()
      }, this.options.timeoutMs ?? DEFAULT_DISPATCH_TIMEOUT_MS)
    })
    try {
      const query = async () => {
        const res = await (this.options.fetch ?? fetch)(this.options.url ?? DEFAULT_DISPATCH_URL, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${this.options.key}` },
          redirect: 'error',
          signal: controller.signal,
          body: JSON.stringify({
            model: this.options.model ?? DEFAULT_DISPATCH_MODEL,
            messages: [
              { role: 'system', content: dispatchSystemPrompt(input.roles, input.known, input.excluded) },
              { role: 'user', content: dispatchUserPrompt(input.channel, input.recent, input.text) },
            ],
            max_tokens: 120, temperature: 0, thinking: { type: 'disabled' },
            response_format: { type: 'json_object' },
          }),
        })
        if (!res.ok) {
          void res.body?.cancel().catch(() => {})
          throw new RequestFailure(`http_${res.status}`)
        }
        const body = await res.json().catch(() => { throw new RequestFailure('bad_json') }) as {
          choices?: Array<{ message?: { content?: string } }>
          usage?: Partial<Usage>
        }
        const raw = body?.choices?.[0]?.message?.content
        if (typeof raw !== 'string') throw new RequestFailure('bad_json')
        let result: Partial<DispatchDecision>
        try { result = JSON.parse(raw) } catch { throw new RequestFailure('bad_json', false) }
        if (!result || typeof result.owner !== 'string' || typeof result.escalate !== 'boolean' || typeof result.reason !== 'string') {
          throw new RequestFailure('bad_json', false)
        }
        const pickedCoordinator = result.owner === this.owner || result.owner === DEFAULT_DISPATCH_OWNER
        if (input.excluded?.has(result.owner) ||
            (!pickedCoordinator && (!input.known.has(result.owner) || !Object.hasOwn(input.roles, result.owner)))) {
          throw new RequestFailure('unknown_owner', false)
        }
        const escalate = result.escalate || pickedCoordinator
        if (escalate && input.excluded?.has(this.owner)) throw new RequestFailure('unknown_owner', false)
        return {
          decision: {
            owner: escalate ? this.owner : result.owner, escalate,
            reason: redactDispatchText(result.reason).trim().split(/\s+/).slice(0, 15).join(' ').slice(0, 180),
            rule: escalate ? 'model_escalation' : 'model_owner',
          },
          usage: {
            prompt_tokens: Number(body.usage?.prompt_tokens) || 0,
            completion_tokens: Number(body.usage?.completion_tokens) || 0,
          },
        }
      }
      return await Promise.race([query(), deadline])
    } finally {
      clearTimeout(timer)
    }
  }
}

export interface DispatchMail {
  id: string
  swarm: string
  text: string
  meta: ChannelMeta
}

interface CompletedMail extends DispatchMail {
  owner: string
  holder?: string
  bounced?: boolean
}

export class CheapDispatch {
  readonly inFlight = new Set<string>()
  private pending: Record<string, DispatchMail>
  private completed: Record<string, CompletedMail>
  private readonly recent = new Map<string, string[]>()

  constructor(private readonly dir: string, readonly model: DispatchModel, readonly enabled = true) {
    this.pending = this.read('cheap-dispatch-pending.json') ?? {}
    this.completed = this.read('cheap-dispatch-completed.json') ?? {}
    if (enabled && !existsSync(join(dir, 'dispatch-roster.json'))) this.write('dispatch-roster.json', DISPATCH_ROSTER)
  }

  private read<T>(file: string): T | undefined {
    try { return JSON.parse(readFileSync(join(this.dir, file), 'utf8')) as T } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err
      return undefined
    }
  }

  private write(file: string, data: unknown): void {
    mkdirSync(this.dir, { recursive: true })
    const tmp = join(this.dir, file + '.tmp')
    const fd = openSync(tmp, 'w', 0o600)
    try { writeFileSync(fd, JSON.stringify(data) + '\n'); fsyncSync(fd) } finally { closeSync(fd) }
    renameSync(tmp, join(this.dir, file))
    this.syncDirectory()
  }

  private syncDirectory(): void {
    const dir = openSync(this.dir, 'r')
    try { fsyncSync(dir) } finally { closeSync(dir) }
  }

  roster(): Readonly<Record<string, string>> {
    const data = this.read<Record<string, unknown>>('dispatch-roster.json') ?? DISPATCH_ROSTER
    if (typeof data !== 'object' || data === null || Array.isArray(data)) throw new Error('invalid_dispatch_roster')
    return Object.fromEntries(Object.entries(data).filter((entry): entry is [string, string] => typeof entry[1] === 'string'))
  }

  remember(channel: string, content: string): void {
    if (!isDispatchContext(content)) return
    const history = [...(this.recent.get(channel) ?? []), redactDispatchText(content).slice(0, 200)].slice(-2)
    this.recent.delete(channel)
    this.recent.set(channel, history)
    if (this.recent.size > 512) this.recent.delete(this.recent.keys().next().value!)
  }

  context(channel: string): readonly string[] { return this.recent.get(channel) ?? [] }
  unresolved(): DispatchMail[] { return Object.values(this.pending) }
  routed(id: string): CompletedMail | undefined { return Object.hasOwn(this.completed, id) ? this.completed[id] : undefined }
  has(id: string): boolean { return Object.hasOwn(this.pending, id) || !!this.routed(id) }

  begin(job: DispatchMail): void {
    const next = { ...this.pending, [job.id]: job }
    this.write('cheap-dispatch-pending.json', next)
    this.pending = next
  }

  finish(job: DispatchMail, owner: string, holder?: string): void {
    const completed = { ...this.completed, [job.id]: { ...job, owner, ...(holder && { holder }) } }
    const ids = Object.keys(completed)
    for (const id of ids.slice(0, Math.max(0, ids.length - 200))) delete completed[id]
    this.write('cheap-dispatch-completed.json', completed)
    this.completed = completed
    if (!Object.hasOwn(this.pending, job.id)) return
    const pending = { ...this.pending }
    delete pending[job.id]
    if (Object.keys(pending).length) {
      this.write('cheap-dispatch-pending.json', pending)
    } else {
      rmSync(join(this.dir, 'cheap-dispatch-pending.json'), { force: true })
      this.syncDirectory()
    }
    this.pending = pending
  }

  markBounced(id: string): void {
    const mail = this.routed(id)
    if (!mail) return
    const next = { ...this.completed, [id]: { ...mail, bounced: true } }
    this.write('cheap-dispatch-completed.json', next)
    this.completed = next
  }
}

export function configuredCheapDispatch(dir: string, env: NodeJS.ProcessEnv): CheapDispatch | undefined {
  const enabled = env.DISCORD_CHEAP_DISPATCH === '1'
  if (!enabled && !existsSync(join(dir, 'cheap-dispatch-pending.json'))) return undefined
  const positiveInt = (raw: string | undefined, fallback: number) => {
    const n = Number(raw)
    return Number.isSafeInteger(n) && n > 0 && n <= 2_147_483_647 ? n : fallback
  }
  return new CheapDispatch(dir, new DispatchModel({
    owner: env.DISCORD_DEFAULT_CHANNEL_OWNER || DEFAULT_DISPATCH_OWNER,
    key: env.DEEPSEEK_API_KEY,
    model: env.DISCORD_CHEAP_DISPATCH_MODEL || DEFAULT_DISPATCH_MODEL,
    url: env.DISCORD_CHEAP_DISPATCH_URL || DEFAULT_DISPATCH_URL,
    timeoutMs: positiveInt(env.DISCORD_CHEAP_DISPATCH_TIMEOUT_MS, DEFAULT_DISPATCH_TIMEOUT_MS),
    failureLimit: positiveInt(env.DISCORD_CHEAP_DISPATCH_BREAKER_FAILURES, 3),
    cooldownMs: positiveInt(env.DISCORD_CHEAP_DISPATCH_BREAKER_COOLDOWN_MS, 60_000),
  }), enabled)
}
