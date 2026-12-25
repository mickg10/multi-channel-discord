import { redactDispatchText, type CheapDispatch, type DispatchMail, type DispatchResult } from './cheap-dispatch.js'
import { SwarmCoordinator } from './swarm-coordinator.js'
import type { ChannelDispatch } from './channel-dispatch.js'
import { MasterPosts } from './master-posts.js'
import { PING_MS, SILENCE_MS } from './keepalive.js'
import { lifecycleLine, type LifecycleFields } from './lifecycle.js'
/**
 * WebSocket message handlers for the router's plugin-facing WS server.
 *
 * Message types handled by dispatchMessage():
 *   register           → handleRegister       — register a new session
 *   deregister         → handleDeregister      — remove a session
 *   rename             → handleRename          — rename a session
 *   reply              → handleReply           — send a message to Discord
 *   react              → handleReact           — add emoji reaction
 *   editMessage        → handleEditMessage     — edit a previously sent message
 *   downloadAttachment → handleDownloadAttachment — download attachments from a message
 *   fetchMessages      → handleFetchMessages   — fetch recent channel messages
 *   askUser            → handleAskUser         — interactive question with buttons/select
 *   permissionRequest  → handlePermissionRequest — forward permission prompt to Discord
 *   registerSkills     → (inline)              — register discovered skills as slash commands
 */

import type { WsMcpOp, PluginToRouterMessage, WsRegistered, WsRenamed, WsError, WsToolResult, WsPermissionVerdict, WsAskUser, WsRegisterSkills, ChannelMeta } from './types.js'
import type { SessionManager, ProjectHistory } from './sessions.js'
import { WAKE_PANE_ID_RE, WAKE_SOCKET_RE, type LeaseReclaimContext } from './name-leases.js'
import type { ChannelOwner, Subscriptions } from './subscriptions.js'
import type { NodeRegistry, Claims } from './nodes.js'
import { agentChannelTopic, type AgentChannelOps, type AgentChannelRegistration, type AgentChannels } from './agent-channels.js'
import { BUS_ALIAS_MAX, isBusAlias } from './bus-alias.js'
import { DEFAULT_SWARM, SEED_SWARM, type SwarmConfig, type SwarmConfigDiff } from './swarm-config.js'
import { holderKey, type SwarmJournal } from './swarm-journal.js'
import type { SwarmChannels } from './swarm-channels.js'
import { identityKey, type Inboxes, type InboxEntry, type PublishMirror } from './inboxes.js'
import { CHANNEL_TOPIC_MAX } from './types.js'
import type { GatewayToRouterMessage, GatewayToolCall, Kind, PublishResult, Target, WakeResult, WsChannelPost } from './types.js'
import type { McpRouterDeps, McpServerDecl } from './mcp.js'
import { newCallId } from './mcp.js'
import { orderByCost, resolveExact, type Activity, type Conversations, type CostClasses, type HumanMail, type Unread, type WakeBudget, type WakeLog } from './wake.js'

/** Guild channel operations the router provides (mockable in tests). */
export interface ChannelOps {
  /** Resolve a channel id, "name" or "#name" to a text channel in the bus guild (scoped to `swarm` for name matches). */
  resolve(ref: string, swarm?: string): Promise<{ id: string; name: string } | null>
  list(swarm?: string): Promise<Array<{ id: string; name: string; topic?: string | null }>>
  create(name: string, topic?: string, swarm?: string): Promise<{ id: string; name: string }>
  /** Move to the archive category (for `swarm`) and set its topic (optional: not all routers support it). */
  archive?(id: string, topic: string, swarm?: string): Promise<void>
  setTopic?(id: string, topic: string, reason: string): Promise<{ id: string; name: string; topic: string | null; previousTopic: string | null }>
}
import { chunk } from './discord.js'
import { noteSent, getStateDir } from './access.js'
import {
  ActionRowBuilder,
  StringSelectMenuBuilder,
  ButtonBuilder,
  ButtonStyle,
  ComponentType,
  type Client,
  type TextBasedChannel,
} from 'discord.js'
import { writeFile, mkdir } from 'node:fs/promises'
import { createHash, randomUUID, timingSafeEqual } from 'node:crypto'
import { join, basename } from 'node:path'

export interface WsData {
  closeHandled?: boolean
  lastPongAt?: number
  fenceMaster?: () => void
  masterFenced?: boolean
  /** Application activity after the client opts into app heartbeats. */
  appSeenAt?: number
  closeReason?: string
  remoteAddress?: string
  sessionName: string | null
  /** The send callback registered with SessionManager, kept for cleanup on close. */
  sendCallback: ((msg: string) => void) | null
  /** True once the plugin has registered with the correct shared secret. */
  authed?: boolean
  /** Set when this connection is a node daemon. */
  nodeName?: string
  legacyHost?: string
  renamed?: boolean
  gateway?: { user: string; agents: Map<string, Target> }
  /** Register-time instance id of the client connection (grant binding). */
  instanceId?: string
  /** Raw swarm string sent on register (kept for config-reload re-normalisation, §2). */
  requestedSwarm?: string
}

export interface WsDeps {
  readonly now?: () => number
  readonly lifecycleLog?: (line: string) => void
  readonly sessions: SessionManager
  readonly history: ProjectHistory
  readonly client: Client
  readonly chatId: () => string | null
  readonly chunkLimit: number
  readonly chunkMode: 'length' | 'newline'
  readonly replyToMode: 'off' | 'first' | 'all'
  readonly stateDir?: string
  readonly onReply?: (chatId: string) => void
  readonly onSessionChange?: () => void
  readonly onSkillsRegistered?: (skills: ReadonlyArray<{ name: string; description: string }>) => void
  /** Discord channel ID used as the shared agent bus (agent <-> agent traffic). */
  readonly busChannelId?: string
  /** Shared secret plugins must present on register. Unset = no auth (localhost-only use). */
  readonly secret?: string
  /** Max bus posts per session per minute (loop guard). Default 12. */
  readonly busMaxPerMinute?: number
  /** Channel subscriptions (agent bus beyond the default channel). */
  readonly subs?: Subscriptions
  readonly channelOps?: ChannelOps
  readonly agentChannels?: AgentChannels
  readonly agentChannelOps?: AgentChannelOps
  /** Durable per-agent inboxes and node-owned (headless) agents. */
  readonly inboxes?: Inboxes
  readonly nodes?: NodeRegistry
  readonly claims?: Claims
  /** Remote MCP over the bus (declaration, admission, audit, pending call map). */
  readonly mcp?: McpRouterDeps
  /**
   * Per-node secrets: node name -> sha256(secret) hex. A listed node must present its own
   * secret; unlisted nodes are rejected when `require` is set (else accepted with a warning).
   */
  readonly nodeSecrets?: () => { readonly hashes: Readonly<Record<string, string>>; readonly require: boolean }
  /** Router-controlled ownership of legacy gateway aliases without a host suffix. */
  readonly gatewayAliasHosts?: () => Readonly<Record<string, string>>
  /** Sessions allowed to manage other sessions' subscriptions (DISCORD_ADMIN_SESSIONS). */
  readonly admins?: ReadonlySet<string>
  /** Topic permissions are keyed by registered identity, never by display alias. */
  readonly topicAdmins?: ReadonlySet<string>
  readonly topicChannelOwners?: ReadonlyMap<string, string>
  /** Channel where every to="human" post lands; everyone receives the human's posts there. */
  readonly humanChannelId?: string
  readonly humanInPlaceSwarms?: ReadonlySet<string>
  /** Bus rules sent once to every session on (first) register. */
  readonly rules?: () => { text: string; seen(name: string): boolean; markSeen(name: string): void } | null
  /** Passive chatter. Not the durable inbox, and not saved across a router restart. */
  readonly unread?: Unread
  readonly costs?: CostClasses
  readonly activity?: Activity
  readonly wakeLog?: WakeLog
  /** Cold-wake cap for non-human mail. Unset = no cap. */
  readonly budget?: WakeBudget
  /** Session that receives untargeted human posts. Exact name. */
  readonly dispatcher?: string
  readonly channelDispatch?: ChannelDispatch
  /** Channel id → owner session. Used when the dispatcher is offline. */
  readonly channelOwners?: ReadonlyMap<string, string>
  /** Channel id -> seat that gets untargeted human posts directly, with no dispatcher or model. */
  readonly channelDefaults?: ReadonlyMap<string, string>
  readonly homeChannels?: ReadonlyMap<string, string>
  /** Delay before premium/standard sessions are woken on an explicit @all. 0 = same turn, cheap first. */
  readonly staggerMs?: number
  /** Clarification for the human when a name was ambiguous or not exact. */
  onRoutingError?: (message: string) => void
  /** Who an untargeted human post woke, or why it woke nobody. */
  onRouteNote?: (message: string) => void
  readonly onAsyncRouteNote?: (meta: ChannelMeta, message: string) => void
  readonly cheapDispatch?: CheapDispatch
  readonly dispatchExclude?: ReadonlySet<string>
  /** Original human posts, so the dispatcher can re-deliver one by message id. */
  readonly humanMail?: HumanMail
  /** conversationId from register. Survives disconnect so a held approval keeps its owner. */
  readonly conversations?: Conversations
  /** Multi-swarm configuration (`swarms-config.json`). Absent/unconfigured = everything is default. */
  readonly coordinator?: SwarmCoordinator<WsData>
  readonly swarmConfig?: SwarmConfig
  /** Name -> swarm journal (`agent-swarms.json`). */
  readonly swarmJournal?: SwarmJournal
  /** Category-derived channel swarm classifier, provisioner, and sweep. */
  readonly swarmChannels?: SwarmChannels
  /** Resolve a swarm's `#general` channel id (for returning undelivered mail on move & deferred rules). */
  readonly swarmGeneralChannel?: (swarm: string) => string | undefined
  /** Lazily ensure/resolve `seed:bridge` channel id for display-only cross-swarm mirroring (§11). */
  readonly seedBridgeChannel?: () => Promise<string | undefined>
  /** Register-time subscription prune callback (wired to SwarmChannels.pruneSessionSubscriptions; §10.4). */
  readonly onRegisterPruneSubs?: (name: string, swarm: string) => void
  /** Max time (ms) to hold a configured non-default permission prompt while `<swarm>:human` is provisioning. Default 30_000. */
  readonly permissionHoldMs?: number
}

/** A file sent inline by a client (the router is remote: it must never open client-named paths). */
export interface InlineFile { readonly name: string; readonly data: string }
export const MAX_FILE_BYTES = 10 * 1024 * 1024
export const MAX_FILES = 4
export const MAX_DOWNLOAD_BYTES = 25 * 1024 * 1024
export const MAX_DOWNLOAD_TOTAL = 45 * 1024 * 1024
type DiscordFile = { attachment: Buffer; name: string }

/** Decode inline files; bare paths are rejected (they would be read on the router host). */
export function decodeFiles(files: unknown): { files: DiscordFile[]; errors: string[] } {
  const out: DiscordFile[] = [], errors: string[] = []
  if (!Array.isArray(files)) return { files: out, errors }
  for (const f of files.slice(0, MAX_FILES)) {
    if (typeof f === 'string') { errors.push(`file path "${f}" ignored: send file contents (update the client)`); continue }
    const g = f as Partial<InlineFile>
    if (typeof g?.name !== 'string' || typeof g.data !== 'string') { errors.push('malformed file entry'); continue }
    const buf = Buffer.from(g.data, 'base64')
    if (buf.length > MAX_FILE_BYTES) { errors.push(`${g.name}: larger than ${MAX_FILE_BYTES / 1048576} MB`); continue }
    out.push({ attachment: buf, name: g.name.replace(/[\/\\]/g, '_').slice(0, 100) || 'file' })
  }
  if (files.length > MAX_FILES) errors.push(`only the first ${MAX_FILES} files were attached`)
  return { files: out, errors }
}

/** Sessions with mode 'pull' (no channel push): their traffic is queued, not pushed. */
const pullSessions = new Set<string>()

/** Every addressable agent name: live sessions plus node agents that are between turns. */
function allNames(deps: Readonly<WsDeps>): string[] {
  const out = new Set(deps.sessions.getSessions().map(s => s.name))
  for (const a of deps.nodes?.list() ?? []) out.add(a.name)
  for (const name of deps.inboxes?.names() ?? []) out.add(name)
  return [...out]
}

const gateways = new WeakMap<Inboxes, Map<string, WsLike>>()

function liveSession(deps: Readonly<WsDeps>, name: string): boolean {
  return deps.sessions.getSessions().some(session => session.name === name)
}

export function directChannelOwner(deps: Readonly<WsDeps>, channelId: string): string | undefined {
  const owner = deps.agentChannels?.owner(channelId)
  return owner ? deps.channelOwners?.get(channelId) ?? owner : undefined
}

export function onlineBusAgent(deps: Readonly<WsDeps>, name: string): boolean {
  const target = deps.inboxes?.target(name)
  return target && deps.inboxes ? !!nativeConnection(deps.inboxes, target) : liveSession(deps, name) || !!deps.nodes?.get(name)
}

export function rewriteGeneratedSwarmName(
  baseName: string,
  swarm: string,
): { ok: true; name: string } | { ok: false; error: 'name too long' } {
  if (swarm === DEFAULT_SWARM) return { ok: true, name: baseName }
  const at = baseName.indexOf('@')
  const colon = baseName.indexOf(':', at === -1 ? 0 : at)
  const projectPart = colon === -1 ? baseName : baseName.slice(colon + 1)
  const rewritten = projectPart.startsWith(`${swarm}/`)
    ? baseName
    : colon === -1
      ? `${swarm}/${baseName}`
      : `${baseName.slice(0, colon + 1)}${swarm}/${projectPart}`
  if (rewritten.length > BUS_ALIAS_MAX) return { ok: false, error: 'name too long' }
  return { ok: true, name: rewritten }
}

export function knownOffline(deps: Readonly<WsDeps>, name: string): boolean {
  return Boolean(
    deps.nodes?.get(name) ||
    deps.inboxes?.hasName(name) ||
    deps.subs?.hasAny(name) ||
    deps.agentChannels?.hasOwner(name) ||
    deps.claims?.hasOwner(name),
  )
}

export function knownSwarm(deps: Readonly<WsDeps>, name: string): string | undefined {
  const live = deps.sessions.getSwarm(name)
  if (live !== undefined) return live
  const journaled = deps.swarmJournal?.get(name)?.swarm
  if (journaled !== undefined) return journaled
  return knownOffline(deps, name) ? DEFAULT_SWARM : undefined
}

export function callerSwarm(deps: Readonly<WsDeps>, name: string): string {
  const live = deps.sessions.getSwarm(name)
  if (live !== undefined) return live
  if (deps.inboxes?.target(name) || deps.nodes?.get(name)) return DEFAULT_SWARM
  return knownSwarm(deps, name) ?? DEFAULT_SWARM
}

export function isCrossSwarm(deps: Readonly<WsDeps>, name: string): boolean {
  return Boolean(deps.swarmConfig?.isConfigured() && deps.swarmConfig.isCrossSwarm(name))
}

export function canCrossAddress(deps: Readonly<WsDeps>, name: string): boolean {
  return Boolean(deps.swarmConfig?.isConfigured() && (deps.swarmConfig.isCrossAddress(name) || deps.swarmConfig.isCrossSwarm(name)))
}

/** Live sessions + offline addressable names whose `knownSwarm` equals `swarm` (§4, §10.6). */
export function swarmMembers(deps: Readonly<WsDeps>, swarm: string): string[] {
  const names = allNames(deps)
  if (!deps.swarmConfig?.isConfigured()) return names
  return names.filter(name => (knownSwarm(deps, name) ?? DEFAULT_SWARM) === swarm)
}

function swarmGeneralId(deps: Readonly<WsDeps>, swarm: string): string | undefined {
  if (swarm === DEFAULT_SWARM) return deps.busChannelId
  return deps.swarmChannels?.generalChannelId(swarm) ?? deps.swarmGeneralChannel?.(swarm)
}

function swarmHumanId(deps: Readonly<WsDeps>, swarm: string): string | undefined {
  if (swarm === DEFAULT_SWARM) return deps.humanChannelId
  return deps.swarmChannels?.humanChannelId(swarm)
}

export type SeedFaultKind = 'unknown_swarm' | 'cross_swarm' | 'undeliverable'
export const SEED_FAULT_RATE_LIMIT_MS = 10 * 60_000
export const SEED_FAULT_GLOBAL_CAP = 20
export const SEED_FAULT_MAX_CHARS = 1_800
const SEED_BRIDGE_DISPLAY_ONLY_ERROR = 'seed:bridge is a display-only mirror channel'

interface SeedFaultTracker {
  readonly perKey: Map<string, number>
  globalTimes: number[]
}
const seedFaultWindows = new WeakMap<SwarmConfig, SeedFaultTracker>()

/** Clear per-config seed fault rate-limit state (for tests). */
export function resetSeedFaultRateLimit(cfg?: SwarmConfig): void {
  if (cfg) seedFaultWindows.delete(cfg)
}

function callerRateKey(deps: Readonly<WsDeps>, actor: string): string {
  const ident = deps.sessions.registeredIdentity(actor)
  if (ident) return `${ident.host ?? qualifiedAliasHost(actor) ?? 'unknown'}:${ident.instanceId}`
  return `${qualifiedAliasHost(actor) ?? 'unknown'}:${actor}`
}

/**
 * Report a comms fault to the `seed` swarm master (unless `seed` is paused), or to `seed:human` (§11).
 * Rate-limited to one notice per `(kind, key)` per 10 minutes AND at most 20 faults per 10 minutes total.
 * Content is truncated to 1,800 chars. No-op when `seed` is not configured.
 */
export function reportSeedFault(
  deps: Readonly<WsDeps>,
  kind: SeedFaultKind,
  swarm: string,
  detail: string,
  opts?: number | { readonly now?: number; readonly rateKey?: string },
): boolean {
  const cfg = deps.swarmConfig
  if (!cfg?.isConfigured() || !cfg.hasSwarm(SEED_SWARM)) return false
  const now = typeof opts === 'number' ? opts : (opts?.now ?? Date.now())
  const normSwarm = (swarm.trim() || 'unknown').slice(0, 64)
  const normKey = ((typeof opts === 'object' ? opts?.rateKey : undefined)?.trim() || normSwarm).slice(0, 128)

  const seedPaused = cfg.isPaused(SEED_SWARM)
  const view = !seedPaused ? deps.coordinator?.election.view(SEED_SWARM, now) : undefined
  const seedMaster = view?.state === 'master' ? view.alias : undefined
  const seedHuman = swarmHumanId(deps, SEED_SWARM)
  if (!seedMaster && !seedHuman) return false

  let tracker = seedFaultWindows.get(cfg)
  if (!tracker) { tracker = { perKey: new Map(), globalTimes: [] }; seedFaultWindows.set(cfg, tracker) }
  tracker.globalTimes = tracker.globalTimes.filter(t => now - t < SEED_FAULT_RATE_LIMIT_MS)
  if (tracker.globalTimes.length >= SEED_FAULT_GLOBAL_CAP) return false

  const key = `${kind}:${normKey}`
  const prev = tracker.perKey.get(key)
  if (prev !== undefined && now - prev < SEED_FAULT_RATE_LIMIT_MS) return false
  if (tracker.perKey.size > 100) {
    for (const [k, at] of tracker.perKey) {
      if (now - at >= SEED_FAULT_RATE_LIMIT_MS) tracker.perKey.delete(k)
    }
  }
  tracker.perKey.set(key, now)
  tracker.globalTimes.push(now)

  const rawContent = `[router → seed] comms fault (${kind}, swarm=${normSwarm}): ${detail}`
  const content = rawContent.length > SEED_FAULT_MAX_CHARS
    ? rawContent.slice(0, SEED_FAULT_MAX_CHARS - 1) + '…'
    : rawContent
  if (seedMaster) {
    const meta: ChannelMeta = {
      ...(seedHuman && { chat_id: seedHuman }),
      user: 'router',
      source: 'agent-bus',
      from: 'router',
      to: seedMaster,
      ts: new Date(now).toISOString(),
    }
    deliverNamed([seedMaster], content, meta, deps)
    return true
  }
  void sendToDiscord(deps.client, seedHuman!, content, undefined, undefined, true)
  return true
}

/** Resolve an optional `swarm` parameter against the caller's permissions (§4, §10.6). */
export function resolveRequestedSwarm(
  deps: Readonly<WsDeps>,
  actor: string,
  requested?: string,
): { ok: true; swarm: string } | { ok: false; error: string } {
  const mySwarm = callerSwarm(deps, actor)
  if (requested === undefined || requested === '') return { ok: true, swarm: mySwarm }
  const cfg = deps.swarmConfig
  if (!cfg?.isConfigured()) {
    return requested === DEFAULT_SWARM ? { ok: true, swarm: DEFAULT_SWARM } : { ok: false, error: 'unknown_swarm' }
  }
  const target = requested.trim()
  if (target !== mySwarm && !isCrossSwarm(deps, actor)) {
    reportSeedFault(deps, 'cross_swarm', mySwarm, `${actor} denied cross-swarm request for swarm "${target}"`)
    return { ok: false, error: 'cross_swarm' }
  }
  if (target === DEFAULT_SWARM) return { ok: true, swarm: DEFAULT_SWARM }
  if (cfg.isRetired(target)) return { ok: false, error: 'retired_swarm' }
  if (!cfg.hasSwarm(target)) {
    reportSeedFault(deps, 'unknown_swarm', mySwarm, `${actor} requested unknown swarm "${target}"`, { rateKey: callerRateKey(deps, actor) })
    return { ok: false, error: 'unknown_swarm' }
  }
  return { ok: true, swarm: target }
}

/** Verify `actor` may operate on `channelId` (§4, §10.4, §11). Handles cache-miss fetch, DMs, threads, retired, unknown, seed:bridge. */
export async function assertChannelInSwarm(
  deps: Readonly<WsDeps>,
  actor: string,
  channelId: string,
): Promise<{ ok: true; swarm: string; dm?: boolean; bridge?: boolean } | { ok: false; error: string }> {
  if (!deps.swarmConfig?.isConfigured() || !deps.swarmChannels) {
    return { ok: true, swarm: DEFAULT_SWARM }
  }
  const mySwarm = callerSwarm(deps, actor)
  const cls = await deps.swarmChannels.resolveChannelSwarm(channelId)
  if (cls.kind === 'unknown') {
    if (deps.swarmChannels.isInitialFetchDone()) {
      reportSeedFault(deps, 'cross_swarm', mySwarm, `${actor} denied access to unknown channel ${channelId}`)
      return { ok: false, error: 'cross_swarm' }
    }
    return { ok: false, error: 'swarm_not_ready' }
  }
  if (cls.kind === 'retired') {
    return { ok: false, error: 'retired_swarm' }
  }
  if (cls.kind === 'dm') {
    const cross = isCrossSwarm(deps, actor)
    if (mySwarm === DEFAULT_SWARM || cross) return { ok: true, swarm: DEFAULT_SWARM, dm: true }
    reportSeedFault(deps, 'cross_swarm', mySwarm, `${actor} denied DM access to channel ${channelId}`)
    return { ok: false, error: 'cross_swarm' }
  }
  // seed:bridge (and its threads) may be read ONLY by callers whose home swarm is seed (§11).
  if (cls.bridge) {
    if (mySwarm === SEED_SWARM) return { ok: true, swarm: cls.swarm, bridge: true }
    reportSeedFault(deps, 'cross_swarm', mySwarm, `${actor} denied access to seed:bridge channel ${channelId}`)
    return { ok: false, error: 'cross_swarm' }
  }
  const cross = isCrossSwarm(deps, actor)
  if (cross || cls.swarm === mySwarm) {
    return { ok: true, swarm: cls.swarm }
  }
  reportSeedFault(deps, 'cross_swarm', mySwarm, `${actor} denied cross-swarm access to channel ${channelId} (swarm=${cls.swarm})`)
  return { ok: false, error: 'cross_swarm' }
}

/** Resolve an exact recipient in `swarm` (+ crossSwarm aliases). Error messages list same-swarm names only (§4). */
function resolveExactInSwarm(
  to: string,
  sameSwarmNames: readonly string[],
  addressableNames: readonly string[],
  swarm: string,
  configured: boolean,
): { ok: true; name: string } | { ok: false; error: string } {
  if (!configured) return resolveExact(to, addressableNames)
  if (addressableNames.includes(to)) return { ok: true, name: to }
  const prefix = sameSwarmNames.filter(n => n.startsWith(to))
  if (prefix.length > 0) {
    return { ok: false, error: `"${to}" is not an exact session name. Matches: ${prefix.join(', ')}. Use the full name.` }
  }
  return { ok: false, error: `No session named "${to}" in swarm ${swarm}. Connected: ${sameSwarmNames.join(', ') || '(none)'}` }
}

function isSwarmCollision(deps: Readonly<WsDeps>, candidate: string, targetSwarm: string, holder: string | undefined): boolean {
  const ks = knownSwarm(deps, candidate)
  if (ks === undefined || ks === targetSwarm) return false
  const entry = deps.swarmJournal?.get(candidate)
  if (holder && entry?.holder && entry.holder === holder) return false
  return true
}

function cleanupJournalEntry(deps: Readonly<WsDeps>, name: string): void {
  if (!deps.swarmJournal) return
  // Use the same predicate as knownOffline so a remembered conversation or other offline state
  // never loses its journal entry and falls back to 'default' on reconnect (B1).
  if (liveSession(deps, name) || knownOffline(deps, name)) return
  deps.swarmJournal.delete(name)
}

/** Entry ids currently being bounced after a swarm move (prevents duplicate notices on rapid A->B->A moves). */
const flushingMovedInboxIds = new Set<string>()

export const MOVE_RECEIPT_TTL_MS = 24 * 60 * 60_000

export interface MoveFailureReceipt {
  readonly msgId: string
  readonly from: string
  readonly to: string
  readonly oldSwarm: string
  readonly newSwarm: string
  readonly reason: 'recipient_moved'
  readonly at: number
}

const moveFailureReceipts = new Map<string, MoveFailureReceipt>()

/** Query unexpired (24 h) swarm-move failure receipts, optionally filtered by sender. */
export function getMoveFailureReceipts(from?: string, now = Date.now()): MoveFailureReceipt[] {
  for (const [id, r] of moveFailureReceipts) {
    if (now - r.at >= MOVE_RECEIPT_TTL_MS) moveFailureReceipts.delete(id)
  }
  const all = [...moveFailureReceipts.values()]
  return from ? all.filter(r => r.from === from) : all
}

export function clearMoveFailureReceipts(): void {
  moveFailureReceipts.clear()
}

function performSwarmMove(deps: Readonly<WsDeps>, name: string, oldSwarm: string, newSwarm: string): void {
  deps.subs?.clear(name)
  deps.claims?.dropByOwner(name)
  const entries = deps.inboxes?.legacy(name, undefined, oldSwarm) ?? []
  if (entries.length === 0) return
  const oldGeneral = oldSwarm === DEFAULT_SWARM ? deps.busChannelId : deps.swarmGeneralChannel?.(oldSwarm)
  const now = Date.now()
  for (const [id, r] of moveFailureReceipts) {
    if (now - r.at >= MOVE_RECEIPT_TTL_MS) moveFailureReceipts.delete(id)
  }
  const toAck: string[] = []
  for (const entry of entries) {
    if (flushingMovedInboxIds.has(entry.id)) continue
    flushingMovedInboxIds.add(entry.id)
    const from = entry.meta.from ?? entry.meta.user ?? 'unknown'
    moveFailureReceipts.set(entry.id, {
      msgId: entry.id,
      from,
      to: name,
      oldSwarm,
      newSwarm,
      reason: 'recipient_moved',
      at: now,
    })
    toAck.push(entry.id)
    reportSeedFault(deps, 'undeliverable', oldSwarm, `msgId=${entry.id} from=${from} to=${name} reason=recipient_moved (${oldSwarm} → ${newSwarm})`, now)
    if (oldGeneral) {
      // Metadata only — never repost entry.content bodies (impl-plan-v2 / T3 consensus).
      const notice = `**[router → undelivered]** msgId=${entry.id} from=${from} to=${name} reason=recipient_moved (${oldSwarm} → ${newSwarm})`
      void sendToDiscord(deps.client, oldGeneral, notice).finally(() => {
        flushingMovedInboxIds.delete(entry.id)
      })
    } else {
      flushingMovedInboxIds.delete(entry.id)
    }
  }
  if (toAck.length > 0) deps.inboxes?.accept(toAck)
}

/** Close live sessions whose swarm changed or whose alias left candidates/crossSwarm/crossAddress on config reload (§10.5, §11). */
export function applySwarmConfigReload(deps: Readonly<WsDeps>, diff: SwarmConfigDiff): string[] {
  const cfg = deps.swarmConfig
  if (!cfg) return []
  const closed: string[] = []
  for (const slot of deps.sessions.getAllSlotInfos()) {
    const lowName = slot.name.toLowerCase()
    const leftPrivileged = diff.leftCandidates.has(lowName) || diff.leftCrossSwarm.has(lowName) || diff.leftCrossAddress.has(lowName)
    const norm = cfg.normalizeSwarm(slot.requestedSwarm)
    const swarmChanged = !norm.ok || norm.swarm !== slot.swarm
    const candSwarm = cfg.candidateSwarm(slot.name)
    const invalidProtected =
      (cfg.isCrossSwarm(slot.name) && slot.swarm !== DEFAULT_SWARM) ||
      (candSwarm !== undefined && candSwarm !== slot.swarm)
    if (cfg.isRetired(slot.swarm)) {
      killSession(deps, slot.name, 'swarm_retired')
      closed.push(slot.name)
      continue
    }
    if (!leftPrivileged && !swarmChanged && !invalidProtected) continue
    deps.sessions.closeSessionSockets(slot.name)
    pullSessions.delete(slot.name)
    offlineDirectChannel(deps, slot.name)
    cleanupJournalEntry(deps, slot.name)
    purgePermissionPromptsForSession(slot.name)
    closed.push(slot.name)
  }
  if (closed.length > 0) deps.onSessionChange?.()
  return closed
}

/** Operator `/kill` termination with full cleanup (impl-plan-v2 #31-1).
 *  When configured: notifies `{ type: 'killed', reconnect: false }` before closing sockets.
 *  Without config: preserves today's deregisterSession path (no `killed` frame, no socket close) plus state cleanup. */
export function killSession(deps: Readonly<WsDeps>, name: string, reason = 'killed_by_operator'): void {
  if (deps.swarmConfig?.isConfigured()) {
    deps.sessions.notifySession(name, JSON.stringify({ type: 'killed', reconnect: false, reason }))
    deps.sessions.closeSessionSockets(name)
  } else {
    try { deps.sessions.deregisterSession(name) } catch {}
  }
  pullSessions.delete(name)
  offlineDirectChannel(deps, name)
  cleanupJournalEntry(deps, name)
  purgePermissionPromptsForSession(name)
  deps.onSessionChange?.()
}

function observeDirectChannel(deps: Readonly<WsDeps>, info: AgentChannelRegistration, collision = false): void {
  const { name } = info
  if (!deps.agentChannels || collision || !isBusAlias(name) ||
      !aliasAllowedOnHost(name, qualifiedAliasHost(name)) || protectedDirectChannelAlias(deps, name)) return
  deps.agentChannels.register(info)
}

function offlineDirectChannel(deps: Readonly<WsDeps>, name: string): void {
  if (!onlineBusAgent(deps, name)) deps.agentChannels?.disconnect(name)
}

function admission(deps: Readonly<WsDeps>, name: string, meta: ChannelMeta): ChannelMeta | undefined {
  const target = deps.inboxes?.target(name)
  const live = liveSession(deps, name)
  const node = deps.nodes?.get(name)
  const conv = target?.conv ?? deps.conversations?.get(name) ?? (!live ? deps.inboxes?.conversation(name) : undefined)
  const direct = meta.chat_id && directChannelOwner(deps, meta.chat_id) === name
  if (!target && !live && !node && !conv && !direct) return undefined
  if (meta.conversation_id && target && meta.conversation_id !== target.conv) return undefined
  return conv && (target || (meta.from_human === 'true' && meta.question_id)) ? { ...meta, conversation_id: conv } : meta
}

// Legacy push has no recipient receipt. A successful transport send is its acceptance point.
function pushLegacy(deps: Readonly<WsDeps>, name: string, entry: InboxEntry): void {
  if (!masterEntryCurrent(deps, name, entry)) { deps.inboxes?.accept([entry.id]); return }
  const meta = { ...entry.meta, queued_at: entry.at, bus_msg_id: entry.id }
  try {
    if (entry.meta.routed === 'master') {
      const candidate = deps.coordinator?.election.connection(entry.swarm ?? DEFAULT_SWARM)
      if (!candidate?.sendCallback || !deps.sessions.isPrimarySender(name, candidate.sendCallback)) return
      candidate.sendCallback(JSON.stringify({ type: 'message', content: entry.content, meta }))
    } else if (!deps.sessions.routeToSession(name, entry.content, meta)) return
  } catch { return }
  deps.inboxes?.accept([entry.id])
}

function nativeConnection(inboxes: Inboxes, target: Target): WsLike | undefined {
  const ws = gateways.get(inboxes)?.get(target.host)
  const registered = ws?.data.gateway?.agents.get(target.alias)
  return registered && identityKey(registered) === identityKey(target) ? ws : undefined
}

function wakeNative(deps: Readonly<WsDeps>, target: Target, entry: InboxEntry, reconcile = false): void {
  const inboxes = deps.inboxes!
  const ws = nativeConnection(inboxes, target)
  if (!ws || identityKey(target) !== entry.key) return
  if (reconcile ? entry.state !== 'uncertain' : entry.state !== 'committed') return
  const attempt = entry.nudgeNumber === undefined
    ? inboxes.mark(entry.key, entry.id, { s: 'uncertain' }) : entry
  try {
    ws.send(JSON.stringify({
      type: 'wake', as: target.alias, msgId: entry.id, n: attempt.nudgeNumber,
      ...(reconcile && { reconcile: true }),
    }))
  } catch {
    // The attempt is durable and will be reconciled on register.
  }
}

function allowsWake(deps: Readonly<WsDeps>, name: string, meta: ChannelMeta): boolean {
  return meta.from_human === 'true' || meta.from === 'router' ||
    (deps.budget?.allow(name, deps.costs?.get(name) ?? 'standard') ?? true)
}

function transport(deps: Readonly<WsDeps>, name: string, entry: InboxEntry): void {
  const target = deps.inboxes?.target(name)
  if (target ? identityKey(target) !== entry.key : entry.key !== name) return
  const live = liveSession(deps, name)
  const cold = !!target || !live
  if (target) {
    if (!nativeConnection(deps.inboxes!, target) || entry.state !== 'committed' ||
        deps.inboxes!.wakePending(entry.key)) return
  } else if (!live && !deps.nodes?.get(name)) return
  if (cold && !allowsWake(deps, name, entry.meta)) return
  const pending = deps.inboxes?.count(name) ?? 0
  if (target) wakeNative(deps, target, entry)
  else if (live && !pullSessions.has(name)) {
    if (deps.swarmConfig?.isConfigured() && (entry.swarm ?? DEFAULT_SWARM) !== (deps.sessions.getSwarm(name) ?? DEFAULT_SWARM)) return
    if (entry.meta.from_human === 'true' && entry.meta.question_id && entry.meta.conversation_id &&
        entry.meta.conversation_id !== deps.conversations?.get(name)) return
    pushLegacy(deps, name, entry)
  } else if (!live) deps.nodes?.wake(name, pending)
  deps.wakeLog?.record({ name, messageId: entry.meta.message_id, pending, cold, at: Date.now() })
}

function inboxSwarmFor(deps: Readonly<WsDeps>, name: string): string | undefined {
  if (!deps.swarmConfig?.isConfigured()) return undefined
  return knownSwarm(deps, name) ?? DEFAULT_SWARM
}

export function deliver(deps: Readonly<WsDeps>, name: string, text: string, meta: ChannelMeta, target?: Target,
  durableRoute?: { key: string; swarm: string; holder?: string }): boolean {
  if (durableRoute && deps.inboxes?.publish(durableRoute.key)) return true
  const stamped = target ? { ...meta, conversation_id: target.conv } : admission(deps, name, meta) ?? (durableRoute && meta)
  if (!stamped) return false
  if (!deps.inboxes) return deps.sessions.routeToSession(name, text, stamped)
  const entrySwarm = durableRoute?.swarm ?? inboxSwarmFor(deps, name)
  const publish = durableRoute && {
    key: durableRoute.key,
    result: { publish_id: durableRoute.key, committed: [name] },
    at: Date.now(), durable: true as const, holder: durableRoute.holder,
  }
  const [entry] = deps.inboxes.commit(
    [{ name, content: text, meta: stamped, ...(target && { target }), ...(entrySwarm && { swarm: entrySwarm }) }], publish,
  )
  logCommit(deps, name, entry!)
  try { transport(deps, name, entry!) } catch (err) { if (!durableRoute) throw err }
  return true
}

function logCommit(deps: Readonly<WsDeps>, name: string, entry: InboxEntry): void {
  const target = deps.inboxes?.target(name)
  let path = 'inbox'
  if (target) {
    if (identityKey(target) === entry.key && nativeConnection(deps.inboxes!, target)) path = 'node'
  } else if (liveSession(deps, name)) {
    if (!pullSessions.has(name)) path = 'push'
  } else if (deps.nodes?.get(name)) path = 'node'
  const safe = (value: string) => value.replace(/[\x00-\x1f\x7f-\x9f]/g, '?')
  const from = entry.meta.from ?? entry.meta.user ?? 'unknown'
  process.stderr.write(`deliver ${entry.id} ${safe(from)} -> ${safe(entry.key)} state=${entry.state} path=${path}\n`)
}

/** Rewrite default-swarm channel references in rules text for non-default swarms (`#human-questions` -> `<swarm>:human`). */
export function formatRulesForSwarm(text: string, swarm: string): string {
  if (swarm === DEFAULT_SWARM) return text
  return text
    .replace(/#human-questions\b/g, `${swarm}:human`)
    .replace(/\bthe #general topic\b/g, `the ${swarm}:general topic`)
}

function sendRulesOnce(deps: Readonly<WsDeps>, name: string): void {
  const r = deps.rules?.()
  if (!r || r.seen(name)) return
  const swarm = deps.sessions.getSwarm(name) ?? DEFAULT_SWARM
  const generalId = swarm === DEFAULT_SWARM ? deps.busChannelId : deps.swarmGeneralChannel?.(swarm)
  // Defer until <swarm>:general exists (§10.4).
  if (swarm !== DEFAULT_SWARM && !generalId) return
  const text = formatRulesForSwarm(r.text, swarm)
  const channel = swarm === DEFAULT_SWARM ? 'rules' : 'general'
  if (deliver(deps, name, text, { source: 'agent-bus', from: 'router', user: 'router', to: name, channel, chat_id: generalId })) {
    r.markSeen(name)
  }
}

/** Deliver deferred bus rules to all live sessions in `swarm` once `<swarm>:general` exists (§10.4). */
export function sendRulesForSwarm(deps: Readonly<WsDeps>, swarm: string): void {
  for (const s of deps.sessions.getSessions()) {
    if ((s.swarm ?? DEFAULT_SWARM) === swarm) sendRulesOnce(deps, s.name)
  }
}

/** Remote MCP over the bus: mcp_list / mcp_describe / mcp_call (see src/mcp.ts). */
function handleMcpOp(ws: WsLike, parsed: WsMcpOp, deps: Readonly<WsDeps>): void {
  const me = ws.data.sessionName
  const { mcp, nodes } = deps
  const reply = (ok: boolean, data: string) => sendToolResult(ws, parsed.requestId, ok, data)
  if (!me || !mcp || !nodes) { reply(false, me ? 'remote MCP disabled on this router' : 'not registered'); return }
  if (parsed.type === 'mcpList') { reply(true, JSON.stringify(mcp.registry.list())); return }
  if (!parsed.server) { reply(false, 'server required'); return }
  const decl = mcp.registry.get(parsed.server)
  if (!decl) {
    mcp.audit.record(me, parsed.server, parsed.method ?? '', parsed.params, 'reject:undeclared')
    reply(false, `server "${parsed.server}" is not declared in the registry`)
    return
  }
  if (parsed.type === 'mcpDescribe') {
    // Declaration plus live tools/list from the hosting node: schemas load lazily, only on describe.
    if (!forwardMcpExec(ws, parsed.requestId, decl, 'tools/list', undefined, mcp, nodes)) {
      reply(false, `hosting node "${decl.node}" is not connected (declaration: ${decl.class}, methods: ${decl.methods.join(', ')})`)
    }
    return
  }
  if (!parsed.method) { reply(false, 'method required'); return }
  const decision = mcp.registry.checkCall(parsed.server, parsed.method, mcp.grants, { session: me, instance: ws.data.instanceId }, parsed.grant)
  if (!decision.ok) {
    mcp.audit.record(me, parsed.server, parsed.method, parsed.params, `reject:${decision.reason}`)
    reply(false, decision.reason)
    return
  }
  mcp.audit.record(me, parsed.server, parsed.method, parsed.params, parsed.grant ? `allow:grant:${parsed.grant}` : 'allow:read-only')
  if (!forwardMcpExec(ws, parsed.requestId, decl, parsed.method, parsed.params, mcp, nodes)) {
    reply(false, `hosting node "${decl.node}" is not connected`)
  }
}

/** Forward one method to the hosting node under a router-minted call id.
 *  The node receives only {callId, server, method, params, timeoutMs} — never command/env. */
function forwardMcpExec(ws: WsLike, clientRequestId: string, decl: McpServerDecl, method: string, params: unknown, mcp: McpRouterDeps, nodes: NodeRegistry): boolean {
  if (!nodes.nodeConnected(decl.node)) return false
  const callId = newCallId()
  mcp.pending.register(callId, ws, clientRequestId, decl.node)
  return nodes.sendToNode(decl.node, {
    type: 'mcpExec', callId, server: decl.name, method,
    ...(params !== undefined && { params }), ...(decl.timeoutMs && { timeoutMs: decl.timeoutMs }),
  })
}

export interface WsLike {
  data: WsData
  send(msg: string): void
  close?(): void
  ping?(): void
}

function logLifecycle(deps: Readonly<WsDeps>, ws: WsLike, event: string, reason: string, fields: Partial<LifecycleFields> = {}): void {
  const name = fields.name ?? ws.data.sessionName
  const identity = name ? deps.sessions.registeredIdentity(name) : undefined
  const line = lifecycleLine(event, { name, instanceId: identity?.instanceId ?? ws.data.instanceId,
    host: ws.data.legacyHost ?? ws.data.nodeName, agent: identity?.agent,
    remoteAddress: ws.data.remoteAddress, reason, ...fields })
  if (deps.lifecycleLog) deps.lifecycleLog(line)
  else process.stderr.write(line)
}

export interface WsHandlers {
  pong(ws: WsLike): void
  sweep(now?: number): void
  open(ws: WsLike): void
  message(ws: WsLike, msg: string | Buffer): void
  close(ws: WsLike): void
}

/** Fetch a text-based channel from Discord, returning null if not found or not text-based. */
async function fetchTextChannelOrNull(client: Client, channelId: string): Promise<TextBasedChannel | null> {
  const ch = await client.channels.fetch(channelId)
  if (!ch || !ch.isTextBased()) return null
  return ch as TextBasedChannel
}

export function inboxError(err: unknown): string {
  return err instanceof Error && /^(stale_term|already_disposed|unknown_master_post|empty_answer|unknown_swarm|swarm_paused|inbox_full|inbox_commit_failed|invalid_receipt|unknown_message|invalid_wake_transition|wake_already_pending|publish_payload_mismatch)$/.test(err.message)
    ? err.message : 'request_failed'
}

export function createSwarmCoordinator(stateDir: string, getDeps: () => Readonly<WsDeps>, now = Date.now): SwarmCoordinator<WsData> {
  return new SwarmCoordinator(new MasterPosts(stateDir), {
    candidates: swarm => getDeps().swarmConfig?.candidatesFor(swarm) ?? [],
    swarms: () => {
      const config = getDeps().swarmConfig
      return config?.isConfigured() ? [DEFAULT_SWARM, ...config.swarmIds()] : []
    },
    paused: swarm => {
      const config = getDeps().swarmConfig
      return !config?.isConfigured() || (swarm !== DEFAULT_SWARM && !config.hasSwarm(swarm)) || config.isPaused(swarm)
    },
    fence: data => data.fenceMaster?.(),
    current: (data, alias) => data.sessionName === alias && Boolean(data.sendCallback &&
      getDeps().sessions.isPrimarySender(alias, data.sendCallback)),
    enqueue: (post, recipients, key, route, term) => {
      const deps = getDeps()
      const inboxes = deps.inboxes
      if (!inboxes) throw new Error('inbox_commit_failed')
      if (inboxes.publish(key)) return
      const messages = recipients.flatMap(name => {
        if (knownSwarm(deps, name) !== post.swarm) return []
        const meta = admission(deps, name, {
          ...post.meta, to: name, routed: route, question_id: post.id,
          ...(term !== undefined && { term: String(term), swarm: post.swarm }),
        })
        return meta ? [{ name, content: post.text, meta, swarm: post.swarm }] : []
      })
      if (route === 'master' && !messages.length) throw new Error('unknown_target')
      const entries = inboxes.commit(messages, {
        key, result: { publish_id: key, committed: messages.map(message => message.name) }, at: now(), durable: true,
      })
      entries.forEach((entry, index) => {
        const name = messages[index]!.name
        logCommit(deps, name, entry)
        try { transport(deps, name, entry) } catch { /* The inbox commit already owns delivery. */ }
      })
    },
    forget: key => getDeps().inboxes?.forgetPublish(key),
    publish: async (post, kind, text, attempted, onAttempt, files) => {
      const deps = getDeps()
      const chatId = post.meta.chat_id
      if (!chatId) throw new Error('swarm_not_ready')
      const channel = deps.swarmChannels?.classifyChannel(chatId)
      if (channel && channel.kind !== 'swarm') throw new Error('swarm_not_ready')
      if (channel?.kind === 'swarm' && channel.swarm !== post.swarm) return 'uncertain'
      const copy = kind === 'answer-copy'
      const human = swarmHumanId(deps, post.swarm)
      if (copy && (!human || human === chatId || deps.humanInPlaceSwarms?.has(post.swarm))) return 'published'
      const destination = copy || kind === 'silent' || kind === 'overdue' || kind === 'uncertain' ? human ?? chatId : chatId
      if (copy) {
        const src = post.meta.channel
        text = src ? text.replace(']** ', `]** (from #${src}) `) : text
      }
      const ch = await fetchTextChannelOrNull(deps.client, destination)
      if (!ch || !('send' in ch)) throw new Error('discord_unavailable')
      const chunks = chunk(text, deps.chunkLimit, deps.chunkMode)
      if (attempted !== undefined && now() - attempted >= 60_000) {
        if (destination !== chatId || chunks.length !== 1 || files?.length) return 'uncertain'
        const recent = await ch.messages.fetch({ limit: 100 })
        const found = recent.some(message => message.author.id === deps.client.user?.id &&
          message.reference?.messageId === post.id && message.content === text)
        return found ? 'published' : 'uncertain'
      }
      onAttempt()
      for (const [index, content] of chunks.entries()) {
        const nonce = createHash('sha256').update(JSON.stringify([post.swarm, post.id, kind, index])).digest('hex').slice(0, 25)
        const sent = await ch.send({
          content, nonce, enforceNonce: true, allowedMentions: { parse: [], repliedUser: false },
          ...(index === 0 && files?.length && { files: files.map(file => ({ name: file.name, attachment: Buffer.from(file.data, 'base64') })) }),
          ...(destination === chatId && index === 0 && { reply: { messageReference: post.id, failIfNotExists: true } }),
        })
        noteSent(sent.id)
      }
      return 'published'
    },
    announce: async (swarm, text) => {
      const deps = getDeps()
      const channel = swarmGeneralId(deps, swarm)
      if (!channel || !deps.client.isReady()) throw new Error('swarm_not_ready')
      if (!await sendToDiscord(deps.client, channel, text, undefined, undefined, true)) throw new Error('discord_unavailable')
    },
    report: error => process.stderr.write(`swarm coordinator: ${inboxError(error)}\n`),
  }, now)
}

function masterEntryCurrent(deps: Readonly<WsDeps>, name: string, entry: InboxEntry): boolean {
  if (entry.meta.routed !== 'master') return true
  const swarm = entry.swarm ?? DEFAULT_SWARM
  const d = deps.coordinator?.get(swarm, entry.meta.message_id ?? '')?.disposition
  const current = deps.coordinator?.election.holder(swarm)
  return !d && current?.master === name && String(current.term) === entry.meta.term
}

function coordinatorTerm(deps: Readonly<WsDeps>, ws: WsLike): number | undefined {
  const coordinator = deps.coordinator
  const name = ws.data.sessionName
  if (!coordinator || !name || !ws.data.sendCallback || !deps.sessions.isPrimarySender(name, ws.data.sendCallback)) return
  const swarm = callerSwarm(deps, name)
  if (coordinator.election.connection(swarm) === ws.data) return coordinator.election.holder(swarm).term
}

function coordinatorActivity(deps: Readonly<WsDeps>, ws: WsLike, term = coordinatorTerm(deps, ws)): void {
  if (term !== undefined && term === coordinatorTerm(deps, ws) && ws.data.sessionName) {
    deps.coordinator?.touch(callerSwarm(deps, ws.data.sessionName), ws.data)
  }
}

export function createWsHandlers(deps: Readonly<WsDeps>): WsHandlers {
  deps.subs?.upgradeNativeAliases((deps.inboxes?.names() ?? []).flatMap<[string, string]>(name => {
    const target = deps.inboxes?.target(name)
    return target ? [[name, identityKey(target)]] : []
  }))
  const clock = deps.now ?? Date.now
  const connections = new Map<WsData, { ws: WsLike; ping: number; app: boolean }>()
  return {
    pong(ws: WsLike): void {
      ws.data.lastPongAt = clock()
      try { deps.coordinator?.election.pong(ws.data, ws.data.lastPongAt) } catch {
        process.stderr.write('swarm coordinator: could not update election on pong\n')
      }
    },
    sweep(now = clock()): void {
      for (const [data, c] of connections) {
        if (c.app && now - (data.appSeenAt ?? 0) > SILENCE_MS) {
          data.closeReason = 'keepalive_timeout'
          this.close(c.ws)
          c.ws.close?.()
        } else if (now - c.ping >= (deps.coordinator?.election.registeredConnection(data) ? 5_000 : PING_MS)) {
          c.ping = now
          try {
            c.ws.ping?.()
            c.ws.send(JSON.stringify({ type: 'ping' }))
          } catch {
            data.closeReason = 'send_failed'
            this.close(c.ws)
            c.ws.close?.()
          }
        }
      }
      deps.coordinator?.sweep()
    },
    open(ws: WsLike): void {
      ws.data.closeHandled = false
      ws.data.appSeenAt = undefined
      connections.set(ws.data, { ws, ping: clock(), app: false })
      ws.send(JSON.stringify({ type: 'ping' }))
    },

    message(ws: WsLike, raw: string | Buffer): void {
      if (ws.data.masterFenced) return
      ws.data.fenceMaster ??= () => {
        ws.data.masterFenced = true
        ws.data.closeReason = 'master_fenced'
        this.close(ws)
        ws.close?.()
      }
      const text = typeof raw === 'string' ? raw : raw.toString()

      let parsed: PluginToRouterMessage
      try {
        parsed = JSON.parse(text) as PluginToRouterMessage
      } catch {
        sendError(ws, 'Invalid JSON')
        return
      }

      if (!parsed || typeof parsed !== 'object') { sendError(ws, 'Invalid frame'); return }
      const connection = connections.get(ws.data)
      if (connection) {
        if (parsed.type === 'ping' || parsed.type === 'pong') connection.app = true
        if (connection.app) ws.data.appSeenAt = clock()
      }
      if (parsed.type === 'ping') { ws.send(JSON.stringify({ type: 'pong' })); return }
      if (parsed.type === 'pong') { ws.data.lastPongAt = clock(); return }
      try {
        if (deps.coordinator?.election.registeredConnection(ws.data) && ws.data.sessionName) {
          deps.coordinator.election.view(callerSwarm(deps, ws.data.sessionName), clock())
          if (ws.data.masterFenced) return
        }
        dispatchMessage(ws, parsed, deps)
      } catch (err) {
        const code = inboxError(err)
        const requestId = (parsed as { requestId?: unknown }).requestId
        try {
          if (typeof requestId === 'string') sendToolResult(ws, requestId, false, code)
          else sendError(ws, code)
        } catch { /* The connection may have closed while sending a result. */ }
      }
    },

    close(ws: WsLike): void {
      if (ws.data.closeHandled) return
      ws.data.closeHandled = true
      connections.delete(ws.data)
      try { deps.coordinator?.election.disconnect(ws.data, clock()) } catch {
        process.stderr.write('swarm coordinator: could not update election on disconnect\n')
      }
      if (ws.data.sessionName || ws.data.nodeName) logLifecycle(deps, ws, 'deregister', ws.data.closeReason ?? 'socket_closed', { name: ws.data.sessionName ?? ws.data.nodeName })
      if (ws.data.gateway && ws.data.nodeName && deps.inboxes) {
        const hosts = gateways.get(deps.inboxes)
        if (hosts?.get(ws.data.nodeName)?.data === ws.data) hosts.delete(ws.data.nodeName)
        const aliases = [...ws.data.gateway.agents.keys()]
        ws.data.gateway = undefined
        ws.data.nodeName = undefined
        ws.data.authed = false
        for (const alias of aliases) offlineDirectChannel(deps, alias)
        return
      }
      if (ws.data.nodeName && ws.data.sendCallback) {
        const names = deps.nodes?.list().filter(agent => agent.node === ws.data.nodeName).map(agent => agent.name) ?? []
        deps.nodes?.unregister(ws.data.nodeName, ws.data.sendCallback)
        for (const name of names) offlineDirectChannel(deps, name)
        deps.onSessionChange?.()
        return
      }
      // Clean up any pending or held permission requests associated with this WS
      purgePermissionPromptsForWs(ws)

      if (ws.data.sessionName) {
        const closingName = ws.data.sessionName
        if (!deps.swarmConfig?.isConfigured()) {
          // Exact pre-multi-swarm disconnect semantics when no config is present (M1).
          pullSessions.delete(closingName)
          const isPrimary = ws.data.sendCallback
            ? deps.sessions.isPrimarySender(closingName, ws.data.sendCallback)
            : true
          if (ws.data.sendCallback) deps.sessions.cleanupSender(ws.data.sendCallback, ws)
          if (isPrimary) {
            try { deps.sessions.deregisterSession(closingName) } catch {}
          }
          offlineDirectChannel(deps, closingName)
          cleanupJournalEntry(deps, closingName)
        } else {
          let deregistered = false
          if (ws.data.sendCallback) {
            deregistered = deps.sessions.removeSocket(closingName, ws.data.sendCallback, ws)
            deps.sessions.cleanupSender(ws.data.sendCallback, ws)
          } else {
            try {
              deps.sessions.deregisterSession(closingName)
              deregistered = true
            } catch {}
          }
          if (deregistered) {
            pullSessions.delete(closingName)
            offlineDirectChannel(deps, closingName)
            cleanupJournalEntry(deps, closingName)
          }
        }
        ws.data.sessionName = null
        ws.data.sendCallback = null
        deps.onSessionChange?.()
      }
    },
  }
}

const GATEWAY_KINDS: ReadonlySet<Kind> = new Set(['claude', 'codex', 'opencode', 'grok', 'agy'])

function matchesSecret(secret: unknown, hash: string | undefined): boolean {
  return typeof secret === 'string' && secret.length > 0 && typeof hash === 'string' && /^[a-f0-9]{64}$/i.test(hash) &&
    timingSafeEqual(createHash('sha256').update(secret).digest(), Buffer.from(hash, 'hex'))
}

function qualifiedAliasHost(alias: string): string | undefined {
  return /^[-\w./]+@([a-z0-9.-]+)(?::[^@]+)?$/i.exec(alias)?.[1]
}

function aliasAllowedOnHost(alias: string, host?: string): boolean {
  const lower = alias.toLowerCase()
  if (!alias || HUMAN_TARGETS.has(lower) || lower === 'router' ||
      /^all(?::(?:synthesis|independent))?$/.test(lower) || lower.startsWith('@all')) return false
  return !alias.includes('@') || (!!host && qualifiedAliasHost(alias) === host)
}

function takeoverKindMatches(name: string, agent: string, incumbent?: string): boolean {
  const kindAndProfile = name.toLowerCase().split('@', 1)[0]
  if (!name.includes('@')) return incumbent === agent
  return kindAndProfile === agent || kindAndProfile.startsWith(agent + '-')
}

function matchesProtectedNames(names: readonly string[], name: string): boolean {
  const lower = name.toLowerCase()
  return names.some(alias => {
    const protectedName = alias.toLowerCase()
    return lower === protectedName || (lower.startsWith(protectedName) && /^(?:-\d+)+$/.test(lower.slice(protectedName.length)))
  })
}

function protectedRenameAlias(deps: Readonly<WsDeps>, name: string): boolean {
  const names = [
    ...(deps.admins ?? []), ...(deps.channelOwners?.values() ?? []), ...(deps.subs?.channelOwnerAliases() ?? []),
    ...(deps.channelDispatch?.aliases() ?? []), ...(deps.channelDispatch?.admins ?? []),
    ...(deps.swarmConfig?.allProtectedAliases() ?? []),
  ]
  return matchesProtectedNames(names, name)
}

/** Excludes admins, channel owners, and master candidates — NOT crossSwarm sessions (§10.5). */
function protectedDirectChannelAlias(deps: Readonly<WsDeps>, name: string): boolean {
  const names = [
    ...(deps.admins ?? []), ...(deps.channelOwners?.values() ?? []), ...(deps.subs?.channelOwnerAliases() ?? []),
    ...(deps.swarmConfig?.allCandidateAliases() ?? []),
  ]
  return matchesProtectedNames(names, name)
}

function gatewayAliasAllowed(deps: Readonly<WsDeps>, alias: string, host: string): boolean {
  if (!/^[-\w.@:/]+$/.test(alias) || !aliasAllowedOnHost(alias, host)) return false
  if (qualifiedAliasHost(alias)) return true
  const owners = deps.gatewayAliasHosts?.()
  return !!owners && Object.hasOwn(owners, alias) && owners[alias] === host
}

const GATEWAY_TOOL_HANDLERS = {
  channelPost: 'channelPost',
  reply: 'reply',
  fetchMessages: 'fetchMessages',
  dispatch: 'dispatch',
  channelDispatch: 'channelDispatch',
  dispatchBounce: 'dispatchBounce',
  busSessions: 'listSessions',
  claim: 'claim',
  releaseClaim: 'releaseClaim',
  listClaims: 'listClaims',
  mcpList: 'mcpList',
  mcpDescribe: 'mcpDescribe',
  mcpCall: 'mcpCall',
  channelList: 'channelList',
  channelSetTopic: 'channelSetTopic',
  channelSubscribe: 'channelSubscribe',
} as const satisfies Record<GatewayToolCall['op'], PluginToRouterMessage['type']>

function handleGateway(ws: WsLike, frame: GatewayToRouterMessage, deps: Readonly<WsDeps>): void {
  const inboxes = deps.inboxes
  const reply = (ok: boolean, data: string) => {
    if (typeof frame.requestId === 'string') sendToolResult(ws, frame.requestId, ok, data)
    else if (!ok) sendError(ws, data)
  }
  if (!inboxes) { reply(false, 'gateway_disabled'); return }
  let hosts = gateways.get(inboxes)
  if (!hosts) { hosts = new Map(); gateways.set(inboxes, hosts) }
  if (frame.type === 'registerGateway') {
    if (ws.data.nodeName || ws.data.sessionName || frame.proto !== 1 ||
        typeof frame.host !== 'string' || !/^[a-z0-9][a-z0-9.-]*$/i.test(frame.host) ||
        typeof frame.user !== 'string' || !/^[a-z0-9_][a-z0-9_.-]*$/i.test(frame.user)) {
      reply(false, 'invalid_gateway_registration')
      return
    }
    const hashes = deps.nodeSecrets?.().hashes
    if (!hashes || !Object.hasOwn(hashes, frame.host) || !matchesSecret(frame.secret, hashes[frame.host])) {
      reply(false, 'invalid_gateway_secret')
      return
    }
    ws.data.nodeName = frame.host
    ws.data.gateway = { user: frame.user, agents: new Map() }
    const previous = hosts.get(frame.host)
    hosts.set(frame.host, ws)
    if (previous) {
      try { previous.send(JSON.stringify({ type: 'replaced', name: frame.host })) } catch {}
      try { previous.close?.() } catch {}
      logLifecycle(deps, ws, 'takeover', 'gateway_replaced', { name: frame.host, host: frame.host, agent: 'gateway' })
    }
    logLifecycle(deps, ws, 'register', 'gateway_registered', { name: frame.host, host: frame.host, agent: 'gateway' })
    ws.send(JSON.stringify({ type: 'gatewayRegistered', host: frame.host, user: frame.user, proto: 1 }))
    reply(true, '{}')
    return
  }
  const host = ws.data.nodeName
  const gateway = ws.data.gateway
  if (!host || !gateway || hosts.get(host)?.data !== ws.data) { reply(false, 'gateway_not_registered'); return }
  if (frame.type === 'registerAgent') {
    if (!GATEWAY_KINDS.has(frame.kind) || typeof frame.conv !== 'string' || !frame.conv.trim() ||
        typeof frame.alias !== 'string' || (frame.host !== undefined && frame.host !== host) ||
        !gatewayAliasAllowed(deps, frame.alias, host) ||
        (deps.nodes?.get(frame.alias) && deps.nodes.get(frame.alias)?.node !== host)) {
      reply(false, 'invalid_agent_registration')
      return
    }
    const existing = inboxes.target(frame.alias)
    if (existing && (existing.host !== host || existing.user !== gateway.user || existing.kind !== frame.kind)) {
      reply(false, 'alias_already_registered')
      return
    }
    const existingSwarm = knownSwarm(deps, frame.alias)
    const candSwarm = deps.swarmConfig?.candidateSwarm(frame.alias)
    if ((existingSwarm !== undefined && existingSwarm !== DEFAULT_SWARM) ||
        (candSwarm !== undefined && candSwarm !== DEFAULT_SWARM)) {
      reply(false, 'cross_swarm')
      return
    }
    const target: Target = { host, user: gateway.user, kind: frame.kind, conv: frame.conv, alias: frame.alias }
    const alreadyRegistered = [...gateway.agents.values()].some(agent => identityKey(agent) === identityKey(target))
    const inheritSubscriptions = inboxes.canInheritLegacy(target)
    inboxes.bind(target)
    if (inheritSubscriptions) deps.subs?.migrateToNative(target.alias, identityKey(target))
    gateway.agents.set(frame.alias, target)
    deps.conversations?.set(frame.alias, frame.conv)
    deps.swarmJournal?.set(frame.alias, DEFAULT_SWARM)
    if (liveSession(deps, frame.alias)) {
      deps.sessions.notifySession(frame.alias, JSON.stringify({ type: 'replaced', name: frame.alias }))
      deps.sessions.deregisterSession(frame.alias)
      pullSessions.delete(frame.alias)
    }
    logLifecycle(deps, ws, 'register', 'native_agent_registered', { name: frame.alias, host, agent: frame.kind })
    ws.send(JSON.stringify({ type: 'agentRegistered', as: frame.alias, target }))
    reply(true, JSON.stringify({ as: frame.alias, target }))
    observeDirectChannel(deps, { name: target.alias, kind: target.kind, host: target.host, swarm: DEFAULT_SWARM })
    if (alreadyRegistered) return
    for (const entry of inboxes.list(identityKey(target))) {
      if (entry.state === 'uncertain') wakeNative(deps, target, entry, true)
      else if (entry.state === 'committed' && (!entry.lease || entry.lease.until <= Date.now())) transport(deps, frame.alias, entry)
    }
    sendRulesOnce(deps, frame.alias)
    deps.onSessionChange?.()
    return
  }
  if (frame.type === 'releaseAgent') {
    const target = typeof frame.alias === 'string' ? inboxes.target(frame.alias) : undefined
    if (target?.host !== host || target.user !== gateway.user) { reply(false, 'invalid_as'); return }
    inboxes.release(frame.alias)
    gateway.agents.delete(frame.alias)
    offlineDirectChannel(deps, frame.alias)
    deps.conversations?.set(frame.alias, '')
    logLifecycle(deps, ws, 'deregister', 'native_agent_released', { name: frame.alias, host, agent: target.kind })
    ws.send(JSON.stringify({ type: 'agentReleased', alias: frame.alias }))
    reply(true, '{}')
    deps.onSessionChange?.()
    return
  }
  const target = 'as' in frame && typeof frame.as === 'string' ? gateway.agents.get(frame.as) : undefined
  const bound = target && inboxes.target(target.alias)
  if (!target || !bound || identityKey(target) !== identityKey(bound)) { reply(false, 'invalid_as'); return }
  if (typeof frame.requestId !== 'string' || !frame.requestId) { sendError(ws, 'requestId required'); return }
  const key = identityKey(target)
  switch (frame.type) {
    case 'agentStatus':
      reply(true, JSON.stringify(agentStatus(deps, target.alias)))
      break
    case 'lease': {
      if (frame.receipt !== undefined && typeof frame.receipt !== 'string') { reply(false, 'invalid_receipt'); return }
      const result = inboxes.lease(key, frame.receipt)
      reply(true, JSON.stringify({ ...result, unread: deps.unread?.take(target.alias) ?? 0 }))
      break
    }
    case 'ack':
      if (typeof frame.leaseId !== 'string' || typeof frame.id !== 'string' || typeof frame.receipt !== 'string') {
        reply(false, 'invalid_receipt'); return
      }
      inboxes.ack(key, frame.leaseId, frame.id, frame.receipt)
      reply(true, '{}')
      break
    case 'mark':
      if (typeof frame.id !== 'string' || frame.state !== 'uncertain') { reply(false, 'invalid_wake_transition'); return }
      inboxes.mark(key, frame.id, { s: 'uncertain' })
      reply(true, '{}')
      break
    case 'wakeResult': {
      const result = frame.result
      if (typeof frame.id !== 'string' || !result || !['woken', 'held', 'refused', 'uncertain', 'unavailable'].includes(result.s) ||
          (result.s === 'woken' && (typeof result.nativeId !== 'string' || !result.nativeId))) {
        reply(false, 'invalid_wake_transition')
        return
      }
      // Persist only the typed fields, never the rest of the incoming frame.
      inboxes.mark(key, frame.id, result.s === 'woken' ? { s: 'woken', nativeId: result.nativeId } : { s: result.s })
      reply(true, '{}')
      break
    }
    case 'gatewayOp': {
      if (typeof frame.op !== 'string' || !Object.hasOwn(GATEWAY_TOOL_HANDLERS, frame.op)) {
        reply(false, 'unsupported_gateway_operation')
        return
      }
      const type = GATEWAY_TOOL_HANDLERS[frame.op]
      const context: WsLike = {
        data: { sessionName: target.alias, instanceId: `native:${identityKey(target)}`, sendCallback: null },
        send(message) {
          if (nativeConnection(inboxes, target)?.data !== ws.data) return
          try { ws.send(message) } catch { /* The gateway may have disconnected during the operation. */ }
        },
      }
      dispatchLegacyMessage(context, { ...frame, type } as PluginToRouterMessage, deps, target)
      break
    }
    case 'busPost': {
      if (typeof frame.text !== 'string') { reply(false, 'busPost requires text'); return }
      const sender: WsLike = { data: { sessionName: target.alias, sendCallback: null }, send: message => ws.send(message) }
      handleBusPost(sender, frame.text, frame.to, deps, [], frame, target)
      break
    }
    default:
      reply(false, 'unsupported_gateway_operation')
  }
}

function agentStatus(deps: Readonly<WsDeps>, name: string) {
  const target = deps.inboxes?.target(name)
  const live = target && deps.inboxes
    ? !!nativeConnection(deps.inboxes, target)
    : liveSession(deps, name)
  const states: Partial<Record<InboxEntry['state'], number>> = {}
  if (target) for (const entry of deps.inboxes!.list(identityKey(target))) {
    states[entry.state] = (states[entry.state] ?? 0) + 1
  }
  return {
    live, mode: live ? (target || pullSessions.has(name) ? 'pull' : 'push') : null,
    pending: deps.inboxes?.count(name) ?? 0, ...(target && { states }),
  }
}

function dispatchMessage(ws: WsLike, parsed: PluginToRouterMessage, deps: Readonly<WsDeps>): void {
  if (ws.data.gateway || ['registerGateway', 'registerAgent', 'releaseAgent', 'lease', 'ack', 'mark', 'wakeResult', 'gatewayOp'].includes(parsed.type)) {
    handleGateway(ws, parsed as GatewayToRouterMessage, deps)
    return
  }
  if (ws.data.sessionName && deps.inboxes?.target(ws.data.sessionName)) {
    ws.send(JSON.stringify({ type: 'replaced', name: ws.data.sessionName }))
    return
  }
  if (deps.secret && parsed.type !== 'register' && parsed.type !== 'registerNode' && !ws.data.authed) {
    sendError(ws, 'Not authenticated: register with the router secret first')
    return
  }
  dispatchLegacyMessage(ws, parsed, deps)
}

function dispatchLegacyMessage(ws: WsLike, parsed: PluginToRouterMessage, deps: Readonly<WsDeps>, sender?: Target): void {
  switch (parsed.type) {
    case 'registerNode': {
      if (deps.secret && !matchesSecret(parsed.secret, createHash('sha256').update(deps.secret).digest('hex'))) { sendError(ws, 'register rejected: bad or missing router secret'); return }
      if (!deps.nodes || !hasString(parsed, 'node') || !Array.isArray(parsed.agents)) { sendError(ws, 'registerNode requires node and agents (and a router with nodes enabled)'); return }
      {
        // The shared router secret only proves "some client of this bus". Node names own wakes
        // and MCP execution, so each node proves its identity with its own secret.
        const ns = deps.nodeSecrets?.()
        const want = ns?.hashes && Object.hasOwn(ns.hashes, parsed.node) ? ns.hashes[parsed.node] : undefined
        const got = (parsed as { nodeSecret?: string }).nodeSecret
        if (want) {
          if (!matchesSecret(got, want)) { sendError(ws, `register rejected: bad or missing node secret for "${parsed.node}"`); return }
        } else if (ns?.require) {
          sendError(ws, `register rejected: node "${parsed.node}" has no node secret on the router`); return
        } else if (ns) {
          process.stderr.write(`discord channel: node "${parsed.node}" registered WITHOUT a node secret (set one; DISCORD_REQUIRE_NODE_SECRET=1 will reject this)\n`)
        }
      }
      for (const a of parsed.agents) {
        if (!a || typeof a.name !== 'string') {
          sendError(ws, 'register rejected: invalid_agent_registration')
          return
        }
        const ks = knownSwarm(deps, a.name)
        const candSwarm = deps.swarmConfig?.candidateSwarm(a.name)
        if ((ks !== undefined && ks !== DEFAULT_SWARM) || (candSwarm !== undefined && candSwarm !== DEFAULT_SWARM)) {
          reportSeedFault(deps, 'cross_swarm', ks ?? candSwarm ?? DEFAULT_SWARM, `node "${parsed.node}" register rejected for "${a.name}"`)
          sendError(ws, `register rejected: cross_swarm (${a.name})`)
          return
        }
      }
      ws.data.authed = true
      ws.data.nodeName = parsed.node
      const send = (m: string) => ws.send(m)
      ws.data.sendCallback = send
      deps.nodes.register(parsed.node, send, parsed.agents)
      logLifecycle(deps, ws, 'register', 'node_registered', { name: parsed.node, host: parsed.node, agent: 'node' })
      ws.send(JSON.stringify({ type: 'nodeRegistered', node: parsed.node, agents: parsed.agents.map(a => a.name) }))
      for (const a of parsed.agents) {
        deps.swarmJournal?.set(a.name, DEFAULT_SWARM)
        observeDirectChannel(deps, { name: a.name, kind: a.kind, host: parsed.node, swarm: DEFAULT_SWARM })
        sendRulesOnce(deps, a.name)
        // Wake agents that have mail waiting from while the node was away.
        const n = deps.inboxes?.count(a.name) ?? 0
        if (n > 0 && !deps.sessions.getSessions().some(s => s.name === a.name)) deps.nodes.wake(a.name, n)
      }
      deps.onSessionChange?.()
      break
    }
    case 'claim':
    case 'releaseClaim':
    case 'listClaims': {
      if (!hasString(parsed, 'requestId')) { sendError(ws, 'claim op requires requestId'); return }
      const me = ws.data.sessionName
      if (!me || !deps.claims) { sendToolResult(ws, parsed.requestId, false, me ? 'claims disabled' : 'not registered'); return }
      const mySwarm = callerSwarm(deps, me)
      if (parsed.type === 'listClaims') {
        sendToolResult(ws, parsed.requestId, true, JSON.stringify(deps.claims.list(deps.swarmConfig?.isConfigured() ? mySwarm : undefined)))
        return
      }
      if (!parsed.task) { sendToolResult(ws, parsed.requestId, false, 'task required'); return }
      if (parsed.type === 'releaseClaim' && parsed.to && deps.swarmConfig?.isConfigured()) {
        const targetSwarm = knownSwarm(deps, parsed.to)
        if (targetSwarm === undefined) {
          sendToolResult(ws, parsed.requestId, false, `No session named "${parsed.to}" in swarm ${mySwarm}`)
          return
        }
        if (targetSwarm !== mySwarm) {
          reportSeedFault(deps, 'cross_swarm', mySwarm, `${me} denied claim handoff to "${parsed.to}" in swarm ${targetSwarm}`)
          sendToolResult(ws, parsed.requestId, false, `cross_swarm: cannot hand off claim in swarm ${mySwarm} to "${parsed.to}" in swarm ${targetSwarm}`)
          return
        }
      }
      const r = parsed.type === 'claim'
        ? deps.claims.claim(parsed.task, me, parsed.note, mySwarm)
        : deps.claims.release(parsed.task, me, parsed.to, mySwarm)
      if (parsed.type === 'claim' && r && typeof r === 'object' && 'won' in r && r.won) coordinatorActivity(deps, ws)
      sendToolResult(ws, parsed.requestId, true, JSON.stringify(r))
      break
    }
    case 'mcpList':
    case 'mcpDescribe':
    case 'mcpCall': {
      if (!hasString(parsed, 'requestId')) { sendError(ws, 'mcp op requires requestId'); return }
      handleMcpOp(ws, parsed, deps)
      break
    }
    case 'mcpResult': {
      // Answer from a node daemon — accepted only from the node the call was forwarded to.
      if (!hasString(parsed, 'callId') || typeof parsed.success !== 'boolean' || !hasString(parsed, 'data')) return
      deps.mcp?.pending.resolve(parsed.callId, ws.data.nodeName, parsed.success, parsed.data)
      break
    }
    case 'agentStatus': {
      // For nodes: is an interactive (push) session holding this name? Then the node must not run
      // a headless turn on the same conversation. Scoped to the owning node (§4).
      const p = parsed as { requestId?: string; agent?: string }
      if (!p.requestId || !p.agent) { sendError(ws, 'agentStatus requires requestId and agent'); return }
      if (deps.swarmConfig?.isConfigured() && ws.data.nodeName) {
        const ownerNode = deps.nodes?.get(p.agent)?.node
        const ks = knownSwarm(deps, p.agent)
        if ((ownerNode && ownerNode !== ws.data.nodeName) || (ks !== undefined && ks !== DEFAULT_SWARM)) {
          reportSeedFault(deps, 'cross_swarm', ks ?? DEFAULT_SWARM, `node "${ws.data.nodeName}" denied agentStatus for "${p.agent}"`)
          sendToolResult(ws, p.requestId, false, 'cross_swarm')
          return
        }
      }
      sendToolResult(ws, p.requestId, true, JSON.stringify(agentStatus(deps, p.agent)))
      break
    }
    case 'inboxPull':
    case 'inboxCount': {
      if (!hasString(parsed, 'requestId')) { sendError(ws, 'inbox op requires requestId'); return }
      const who = parsed.type === 'inboxCount' ? parsed.agent : ws.data.sessionName
      if (!who) { sendToolResult(ws, parsed.requestId, false, 'not registered'); return }
      if (parsed.type === 'inboxCount') {
        if (deps.swarmConfig?.isConfigured() && ws.data.nodeName) {
          const ownerNode = deps.nodes?.get(who)?.node
          const ks = knownSwarm(deps, who)
          if ((ownerNode && ownerNode !== ws.data.nodeName) || (ks !== undefined && ks !== DEFAULT_SWARM)) {
            reportSeedFault(deps, 'cross_swarm', ks ?? DEFAULT_SWARM, `node "${ws.data.nodeName}" denied inboxCount for "${who}"`)
            sendToolResult(ws, parsed.requestId, false, 'cross_swarm')
            return
          }
        }
        sendToolResult(ws, parsed.requestId, true, String(deps.inboxes?.count(who) ?? 0))
      } else {
        // Legacy check_inbox keeps its bare array or {messages, unread} format and
        // accepts mail on a successful push or pull result. Gateway aliases use
        // structured leases and an echoed receipt instead.
        const bound = deps.conversations ? (deps.conversations.get(who) ?? null) : undefined
        const pullSwarm = deps.swarmConfig?.isConfigured() ? (deps.sessions.getSwarm(who) ?? DEFAULT_SWARM) : undefined
        const allEntries = deps.inboxes?.legacy(who, bound, pullSwarm) ?? []
        const entries = allEntries.filter(entry => entry.meta.routed !== 'master')
        const messages = entries.map(({ content, meta, at }) => ({ content, meta, at }))
        const withUnread = (parsed as { withUnread?: boolean }).withUnread === true
        const unread = withUnread ? (deps.unread?.take(who) ?? 0) : 0
        sendToolResult(ws, parsed.requestId, true, JSON.stringify(withUnread ? { messages, unread } : messages))
        deps.inboxes?.accept(entries.map(entry => entry.id))
      }
      break
    }
    case 'dispatch':
      handleDispatch(ws, parsed, deps, sender)
      break
    case 'channelDispatch':
      handleChannelDispatch(ws, parsed, deps, sender)
      break
    case 'dispatchBounce':
      handleCheapBounce(ws, parsed, deps, sender)
      break
    case 'masterAssign': {
      const name = ws.data.sessionName
      if (typeof parsed.requestId !== 'string') return
      if (!deps.coordinator || sender || !name || !ws.data.sendCallback || !deps.sessions.isPrimarySender(name, ws.data.sendCallback)) {
        sendToolResult(ws, parsed.requestId, false, 'stale_term')
        return
      }
      const swarm = callerSwarm(deps, name)
      const coordinator = deps.coordinator
      coordinator.election.authorize(swarm, ws.data, parsed.term, (deps.now ?? Date.now)())
      const post = coordinator.get(swarm, parsed.msgId)
      if (!post) throw new Error('unknown_master_post')
      if (!post.disposition) {
        const owner = parsed.owner
        if (typeof owner !== 'string' || knownSwarm(deps, owner) !== swarm ||
            (owner !== name && post.topic && (!post.meta.chat_id || !channelSubscribers(deps, post.meta.chat_id).includes(owner)))) {
          sendToolResult(ws, parsed.requestId, false, 'invalid_owner')
          return
        }
        if (!admission(deps, owner, post.meta)) { sendToolResult(ws, parsed.requestId, false, 'unknown_target'); return }
      }
      const owner = coordinator.assign(swarm, parsed.msgId, parsed.owner, ws.data, parsed.term)
      sendToolResult(ws, parsed.requestId, true, JSON.stringify({ owner, msgId: parsed.msgId }))
      break
    }
    case 'masterDemote': {
      const name = ws.data.sessionName
      if (typeof parsed.requestId !== 'string') return
      if (!deps.coordinator || sender || !name || !ws.data.sendCallback || !deps.sessions.isPrimarySender(name, ws.data.sendCallback) ||
          !isCrossSwarm(deps, name)) {
        sendToolResult(ws, parsed.requestId, false, 'forbidden')
        return
      }
      sendToolResult(ws, parsed.requestId, true, demoteSwarmMaster(deps, parsed.swarm, parsed.alias))
      break
    }
    case 'busPost': {
      const requestId = typeof parsed.requestId === 'string' ? parsed.requestId : undefined
      if (!hasString(parsed, 'text')) {
        sendOperationError(ws, requestId, 'busPost requires text')
        return
      }
      if (handleMasterAnswer(ws, parsed, deps, sender)) return
      const { files, errors } = decodeFiles((parsed as { files?: unknown }).files)
      for (const e of errors) sendError(ws, e)
      handleBusPost(ws, parsed.text, parsed.to, deps, files, parsed, sender)
      break
    }
    case 'channelPost': {
      const requestId = typeof parsed.requestId === 'string' ? parsed.requestId : undefined
      if (!hasString(parsed, 'channel') || !hasString(parsed, 'text')) {
        sendOperationError(ws, requestId, 'channelPost requires channel and text')
        return
      }
      const { files, errors } = decodeFiles(parsed.files)
      if (errors.length && requestId) { sendOperationError(ws, requestId, errors.join(', ')); return }
      for (const error of errors) sendError(ws, error)
      void handleChannelPost(ws, parsed, deps, files, sender).catch(err => sendOperationError(ws, requestId, inboxError(err)))
      break
    }
    case 'channelList':
    case 'channelSetTopic':
    case 'channelCreate':
    case 'channelSubscribe':
    case 'channelUnsubscribe':
    case 'channelArchive':
      if (!hasString(parsed, 'requestId')) {
        sendError(ws, 'channel operation requires requestId')
        return
      }
      void handleChannelOp(ws, parsed, deps, sender)
      break
    case 'listSessions':
      if (!hasString(parsed, 'requestId')) {
        sendError(ws, 'listSessions requires requestId')
        return
      }
      {
        const caller = ws.data.sessionName
        let targetSwarm: string | undefined
        if (deps.swarmConfig?.isConfigured()) {
          if (!caller) { sendToolResult(ws, parsed.requestId, false, 'not registered'); return }
          const req = resolveRequestedSwarm(deps, caller, parsed.swarm)
          if (!req.ok) { sendToolResult(ws, parsed.requestId, false, req.error); return }
          targetSwarm = req.swarm
        }
        const row = (name: string, swarm: string) => ({
          ...(deps.swarmConfig?.isConfigured() && { swarm }),
          ...(deps.coordinator?.enabled(swarm) && deps.swarmConfig?.isConfigured() && (() => {
            const current = deps.coordinator.election.holder(swarm)
            return { master: current.master === name, term: current.term }
          })()),
          costClass: deps.costs?.get(name) ?? 'standard',
          pending: deps.inboxes?.count(name) ?? 0,
          unread: deps.unread?.count(name) ?? 0,
          ...(deps.activity?.lastPost(name) && { lastPost: deps.activity.lastPost(name) }),
        })
        const live = deps.sessions.getSessions()
          .filter(s => targetSwarm === undefined || (s.swarm ?? DEFAULT_SWARM) === targetSwarm)
          .map(s => ({
            name: s.name, projectPath: s.projectPath, connectedAt: new Date(s.connectedAt).toISOString(),
            state: deps.nodes?.get(s.name) ? 'running' : 'live',
            ...(deps.nodes?.get(s.name) && { node: deps.nodes.get(s.name)!.node }),
            ...row(s.name, s.swarm ?? DEFAULT_SWARM),
          }))
        const native = []
        const inboxes = deps.inboxes
        if (inboxes && (targetSwarm === undefined || targetSwarm === DEFAULT_SWARM)) for (const name of inboxes.names()) {
          const target = inboxes.target(name)
          if (!target) continue
          native.push({
            name, projectPath: '', connectedAt: '', node: target.host,
            state: nativeConnection(inboxes, target) ? 'live' : 'idle',
            ...row(name, DEFAULT_SWARM),
          })
        }
        const liveNames = new Set([...live, ...native].map(s => s.name))
        const asleep = (targetSwarm === undefined || targetSwarm === DEFAULT_SWARM ? deps.nodes?.list() ?? [] : [])
          .filter(a => !liveNames.has(a.name)).map(a => ({
            name: a.name, projectPath: a.cwd ?? '', connectedAt: '', state: 'idle', node: a.node,
            ...row(a.name, DEFAULT_SWARM),
          }))
        sendToolResult(ws, parsed.requestId, true, JSON.stringify([...live, ...native, ...asleep]))
      }
      break
    case 'register': {
      if (!hasString(parsed, 'name') || !hasString(parsed, 'projectPath')) {
        sendError(ws, 'register requires name and projectPath')
        return
      }
      if (deps.secret && (parsed as { secret?: string }).secret !== deps.secret) {
        sendError(ws, 'register rejected: bad or missing router secret')
        return
      }
      const rawSwarm = typeof parsed.swarm === 'string' ? parsed.swarm : undefined
      const normSwarm = deps.swarmConfig ? deps.swarmConfig.normalizeSwarm(rawSwarm) : { ok: true as const, swarm: DEFAULT_SWARM }
      if (!normSwarm.ok) {
        const callerHost = ws.data.legacyHost ??
          (typeof parsed.host === 'string' && parsed.host.trim() ? parsed.host.trim() : undefined) ??
          qualifiedAliasHost(parsed.name.trim()) ??
          ws.data.remoteAddress ??
          'unknown'
        const callerInst = typeof parsed.instanceId === 'string' && parsed.instanceId.trim() ? parsed.instanceId.trim() : 'anon'
        reportSeedFault(deps, 'unknown_swarm', 'unknown', `register rejected for "${parsed.name}" (swarm="${rawSwarm ?? ''}")`, {
          rateKey: `${callerHost}:${callerInst}`,
        })
        sendError(ws, 'register rejected: unknown_swarm')
        return
      }
      const swarm = normSwarm.swarm
      if (deps.swarmConfig?.isPaused(swarm)) { sendError(ws, 'register rejected: swarm_paused'); return }
      const rawNormalized = parsed.name.trim()
      let normalized = rawNormalized
      if (parsed.generated === true && swarm !== DEFAULT_SWARM) {
        const rewritten = rewriteGeneratedSwarmName(rawNormalized, swarm)
        if (!rewritten.ok) {
          sendError(ws, `register rejected: ${rewritten.error}`)
          return
        }
        normalized = rewritten.name
      }
      // Canonicalize protected aliases to configured casing so mixed-case variants cannot duplicate a protected seat.
      normalized = deps.swarmConfig?.canonicalProtectedAlias(normalized) ?? normalized
      const host = ws.data.legacyHost ?? parsed.host ?? qualifiedAliasHost(normalized)
      if ((parsed.host !== undefined && (typeof parsed.host !== 'string' || !/^[a-z0-9][a-z0-9.-]*$/i.test(parsed.host) || parsed.host !== host)) ||
          !isBusAlias(normalized) || !aliasAllowedOnHost(normalized, host)) {
        sendError(ws, 'register rejected: invalid_bus_alias')
        return
      }
      if (parsed.role === 'master' && parsed.mode === 'pull') {
        sendError(ws, 'register rejected: pull_mode_master')
        return
      }
      if (deps.swarmConfig?.isCrossSwarm(normalized) && swarm !== DEFAULT_SWARM) {
        sendError(ws, 'register rejected: protected_alias')
        return
      }
      const candSwarm = deps.swarmConfig?.candidateSwarm(normalized)
      if (candSwarm !== undefined && candSwarm !== swarm) {
        sendError(ws, 'register rejected: protected_alias')
        return
      }
      if (swarm === DEFAULT_SWARM && deps.inboxes?.target(normalized)) {
        ws.send(JSON.stringify({ type: 'replaced', name: normalized }))
        return
      }
      const agent = typeof parsed.agent === 'string' && /^[a-z0-9]+(?:-[a-z0-9]+)*$/i.test(parsed.agent)
        ? parsed.agent.toLowerCase() : undefined
      const wakePane = typeof parsed.wakePane === 'string' && WAKE_PANE_ID_RE.test(parsed.wakePane.trim())
        ? parsed.wakePane.trim() : undefined
      const tmuxSocket = typeof parsed.tmuxSocket === 'string' && WAKE_SOCKET_RE.test(parsed.tmuxSocket.trim())
        ? parsed.tmuxSocket.trim() : undefined
      const conversationId = typeof parsed.conversationId === 'string' ? parsed.conversationId : ''
      const existingByInstance = parsed.instanceId ? deps.sessions.findByInstance(parsed.instanceId, host) : undefined
      const sameInstanceSwarmMove = !!existingByInstance && existingByInstance.swarm !== swarm
      const rawIncumbent = deps.sessions.registeredIdentity(normalized)
      const incumbent = sameInstanceSwarmMove && existingByInstance.name === normalized ? undefined : rawIncumbent
      const strictLeases = Boolean(deps.swarmConfig?.isConfigured())
      const leaseReclaim: LeaseReclaimContext | undefined = strictLeases
        ? { allowPaneReclaim: true, wakePane, tmuxSocket, agent }
        : undefined
      const unidentifiedStrict = strictLeases && !parsed.instanceId
      if (incumbent && parsed.reclaimOnly === true) { logLifecycle(deps, ws, 'takeover_refused', 'name_occupied', { name: normalized, instanceId: parsed.instanceId, host, agent }); sendError(ws, 'name_occupied'); return }
      // When configured, unidentified callers cannot claim implicit pull takeover or explicit takeover (NameLeases guard).
      const rawTakeover = !unidentifiedStrict && (parsed.takeover === true || (parsed.takeover === undefined && parsed.mode === 'pull'))
      // A cross-swarm takeover (including implicit pull-mode takeover) is a plain registration and gets -N (§2).
      const takeover = incumbent && incumbent.swarm !== swarm ? false : rawTakeover
      if (incumbent && takeover) {
        const sameInstance = incumbent.instanceId === parsed.instanceId && incumbent.host === host
        const valid = !!agent && takeoverKindMatches(normalized, agent, incumbent.agent)
        // Older clients can prove continuity by the instance already in the slot.
        if (!valid && !(sameInstance && parsed.agent === undefined)) {
          logLifecycle(deps, ws, 'takeover_refused', 'agent_kind_mismatch', { name: normalized, instanceId: parsed.instanceId, host, agent })
          sendError(ws, 'takeover_refused')
          return
        }
        if (!sameInstance && deps.sessions.answeredRecently(normalized, (deps.now ?? Date.now)(), SILENCE_MS)) {
          process.stderr.write(JSON.stringify({ event: 'takeover_refused', reason: 'holder_live', name: normalized,
            instanceId: parsed.instanceId ?? null, host: host ?? null, agent: agent ?? null,
            remoteAddress: (ws.data as WsData & { remoteAddress?: string }).remoteAddress ?? null }) + '\n')
          ws.send(JSON.stringify({ type: 'takeover_refused', name: normalized, reason: 'holder_live' }))
          return
        }
      }
      const holder = holderKey(host, parsed.instanceId)
      const reserved = (candidate: string) =>
        !!deps.inboxes?.target(candidate) || isSwarmCollision(deps, candidate, swarm, holder)
      const exact = !unidentifiedStrict && (takeover || parsed.reclaimOnly === true)
      const willMerge = !!existingByInstance && existingByInstance.swarm === swarm && existingByInstance.name === normalized
      // Protected aliases carry rights only in exact form; reject if register would assign -N (§10.5).
      // When offline (!incumbent), require lease-holder match or identified pinned takeover (not unidentified or implicit pull).
      if (!willMerge && deps.swarmConfig?.isExactProtectedAlias(normalized)) {
        const ignoreLive = sameInstanceSwarmMove ? existingByInstance.name : (incumbent && takeover ? normalized : undefined)
        const canBypassLease = (!unidentifiedStrict && parsed.takeover === true) || (!!incumbent && takeover)
        const collides = reserved(normalized) ||
          (!canBypassLease && deps.sessions.wouldCollide(normalized, reserved, parsed.instanceId, host, ignoreLive, strictLeases, leaseReclaim))
        if (collides) {
          sendError(ws, 'register rejected: protected_alias')
          return
        }
      }

      let siblingSockets: WsLike[] = []
      if (sameInstanceSwarmMove) {
        siblingSockets = deps.sessions.detachSockets(existingByInstance.name, ws)
        pullSessions.delete(existingByInstance.name)
        if (existingByInstance.name !== normalized) {
          performSwarmMove(deps, existingByInstance.name, existingByInstance.swarm, swarm)
          offlineDirectChannel(deps, existingByInstance.name)
          cleanupJournalEntry(deps, existingByInstance.name)
        }
      }
      if (incumbent && takeover) {
        const sameInstance = incumbent.instanceId === parsed.instanceId && incumbent.host === host
        const sameConversation = !!conversationId && conversationId === incumbent.conversationId
        const differentConversation = !!conversationId && !!incumbent.conversationId && !sameConversation
        const kind = agent ?? incumbent.agent ?? normalized.toLowerCase().split('@', 1)[0]!
        const codex = kind === 'codex' || kind.startsWith('codex-') || kind === 'chatgpt-codex'
        const reclaimable = !differentConversation && (!codex || sameInstance || sameConversation)
        logLifecycle(deps, ws, 'takeover', 'explicit_takeover', { name: normalized, instanceId: parsed.instanceId, host, agent })
        deps.sessions.notifySession(normalized, JSON.stringify({
          type: 'replaced', name: normalized, ...(!reclaimable && { reclaim: false }),
        }))
        deps.sessions.deregisterSession(normalized)
      }

      ws.data.authed = true
      ws.data.legacyHost = host
      ws.data.requestedSwarm = rawSwarm
      // A takeover, or a reclaim of a name this client was moved off, asks for that exact
      // name: another instance's lease does not hold it. Any other registration is steered
      // by leases (see name-leases.ts).
      const prevJournalSwarm = (sameInstanceSwarmMove && existingByInstance.name === normalized)
        ? existingByInstance.swarm
        : deps.swarmJournal?.get(normalized)?.swarm
      const prevJournalHolder = deps.swarmJournal?.get(normalized)?.holder
      const movingSameName = !!prevJournalSwarm && prevJournalSwarm !== swarm &&
        (sameInstanceSwarmMove || (!!holder && prevJournalHolder === holder))

      handleRegister(ws, normalized, parsed.projectPath, parsed.instanceId, deps, {
        agent, wakePane, tmuxSocket, conversationId, host, swarm, requestedSwarm: rawSwarm, ws,
      }, exact, reserved, parsed.role, movingSameName ? prevJournalSwarm : undefined, strictLeases, leaseReclaim)

      if (siblingSockets.length > 0) {
        const movedMsg = JSON.stringify({ type: 'swarm_changed', swarm })
        for (const sibling of siblingSockets) {
          try { sibling.send(movedMsg) } catch {}
        }
      }
      if (ws.data.sessionName) {
        observeDirectChannel(deps, { name: ws.data.sessionName, kind: agent ?? (host ? normalized.split('@')[0] : undefined), host, swarm }, ws.data.sessionName !== normalized)
        deps.conversations?.set(ws.data.sessionName, conversationId)
        if (conversationId) deps.inboxes?.remember(ws.data.sessionName, conversationId)
        if (parsed.role === 'master' && deps.swarmConfig?.isCandidate(ws.data.sessionName, swarm) &&
            ws.data.sendCallback && deps.sessions.isPrimarySender(ws.data.sessionName, ws.data.sendCallback)) {
          deps.coordinator?.election.register(swarm, ws.data.sessionName, ws.data, (deps.now ?? Date.now)())
        } else {
          deps.coordinator?.election.disconnect(ws.data, (deps.now ?? Date.now)())
        }
        const cid = deps.conversations ? (deps.conversations.get(ws.data.sessionName) ?? null) : undefined
        if ((parsed as { mode?: string }).mode === 'pull') pullSessions.add(ws.data.sessionName)
        else {
          pullSessions.delete(ws.data.sessionName)
          // Messages queued while this agent was offline. Approvals for another conversation stay queued.
          // Skip legacy push during a swarm move (rows are being reposted to old general or left unacked).
          if (!movingSameName) {
            const regSwarm = deps.swarmConfig?.isConfigured() ? swarm : undefined
            for (const entry of deps.inboxes?.legacy(ws.data.sessionName, cid, regSwarm) ?? []) {
              if (!flushingMovedInboxIds.has(entry.id)) pushLegacy(deps, ws.data.sessionName, entry)
            }
          }
        }
        sendRulesOnce(deps, ws.data.sessionName)
        deps.costs?.set(ws.data.sessionName, (parsed as { costClass?: unknown }).costClass)
        if (parsed.role === 'master') deps.coordinator?.sweep()

      }
      break
    }
    case 'deregister':
      deps.coordinator?.election.disconnect(ws.data, (deps.now ?? Date.now)())
      handleDeregister(ws, deps)
      break
    case 'rename': {
      const requestId = typeof parsed.requestId === 'string' ? parsed.requestId : undefined
      const name = typeof parsed.name === 'string' ? parsed.name.trim() : undefined
      if (!isBusAlias(name) || !aliasAllowedOnHost(name, ws.data.legacyHost) || protectedRenameAlias(deps, name)) {
        sendOperationError(ws, requestId, 'invalid_bus_alias')
        return
      }
      if (deps.inboxes?.target(name)) { sendOperationError(ws, requestId, 'alias already registered'); return }
      handleRename(ws, name, deps, requestId)
      break
    }
    case 'reply': {
      const requestId = typeof parsed.requestId === 'string' ? parsed.requestId : undefined
      if (!hasString(parsed, 'text') || (parsed.chatId !== undefined && typeof parsed.chatId !== 'string') ||
          (parsed.replyTo !== undefined && typeof parsed.replyTo !== 'string')) {
        sendOperationError(ws, requestId, 'reply requires text and valid channel and message IDs')
        return
      }
      const { files, errors } = decodeFiles(parsed.files)
      if (errors.length && requestId) { sendOperationError(ws, requestId, errors.join(', ')); return }
      for (const error of errors) sendError(ws, error)
      const core = parsed.chatId ? deps.swarmChannels?.isSwarmCoreChannel(parsed.chatId) : null
      if ((deps.busChannelId && parsed.chatId === deps.busChannelId) || core?.role === 'general') {
        handleBusPost(ws, parsed.text, undefined, deps, files, { ...(requestId && { requestId }), ...(core && { swarm: core.swarm }) }, sender, false)
        break
      }
      void handleReply(ws, parsed.text, parsed.replyTo, files, deps, parsed.chatId, requestId, sender)
      break
    }
    case 'react': {
      const requestId = typeof parsed.requestId === 'string' ? parsed.requestId : undefined
      if (!hasString(parsed, 'chatId') || !hasString(parsed, 'messageId') || !hasString(parsed, 'emoji')) {
        sendOperationError(ws, requestId, 'react requires chatId, messageId, and emoji')
        return
      }
      if (canAccessDirectChannel(ws, deps, parsed.chatId, requestId, sender)) {
        handleReact(ws, parsed.chatId, parsed.messageId, parsed.emoji, deps, requestId)
      }
      break
    }
    case 'editMessage':
      if (!hasString(parsed, 'requestId') || !hasString(parsed, 'chatId') || !hasString(parsed, 'messageId') || !hasString(parsed, 'text')) {
        sendError(ws, 'editMessage requires requestId, chatId, messageId, and text')
        return
      }
      if (canAccessDirectChannel(ws, deps, parsed.chatId, parsed.requestId, sender)) {
        handleEditMessage(ws, parsed.requestId, parsed.chatId, parsed.messageId, parsed.text, deps)
      }
      break
    case 'downloadAttachment':
      if (!hasString(parsed, 'requestId') || !hasString(parsed, 'chatId') || !hasString(parsed, 'messageId')) {
        sendError(ws, 'downloadAttachment requires requestId, chatId, and messageId')
        return
      }
      if (canAccessDirectChannel(ws, deps, parsed.chatId, parsed.requestId, sender)) {
        handleDownloadAttachment(ws, parsed.requestId, parsed.chatId, parsed.messageId, deps)
      }
      break
    case 'fetchMessages':
      if (!hasString(parsed, 'requestId') || !hasString(parsed, 'channel')) {
        sendError(ws, 'fetchMessages requires requestId and channel')
        return
      }
      handleFetchMessages(ws, parsed.requestId, parsed.channel, parsed.limit, deps, parsed.swarm, sender)
      break
    case 'askUser':
      if (!hasString(parsed, 'requestId') || !hasString(parsed, 'chatId') || !hasString(parsed, 'question')) {
        sendError(ws, 'askUser requires requestId, chatId, and question')
        return
      }
      if (canAccessDirectChannel(ws, deps, parsed.chatId, parsed.requestId, sender)) {
        handleAskUser(ws, parsed.requestId, parsed.chatId, parsed.question, parsed.options ?? [], deps)
      }
      break
    case 'permissionRequest':
      if (!hasString(parsed, 'requestId') || !hasString(parsed, 'toolName') || !hasString(parsed, 'description') || !hasString(parsed, 'inputPreview')) {
        sendError(ws, 'permissionRequest requires requestId, toolName, description, and inputPreview')
        return
      }
      handlePermissionRequest(ws, parsed.requestId, parsed.toolName, parsed.description, parsed.inputPreview, deps)
      break
    case 'registerSkills':
      if (!Array.isArray(parsed.skills)) {
        sendError(ws, 'registerSkills requires skills array')
        return
      }
      // Non-default registerSkills is ignored (§10.6).
      if (deps.swarmConfig?.isConfigured() && ws.data.sessionName && callerSwarm(deps, ws.data.sessionName) !== DEFAULT_SWARM) {
        break
      }
      deps.onSkillsRegistered?.(parsed.skills)
      break
    default:
      sendError(ws, `Unknown message type: ${(parsed as { type: string }).type}`)
  }
}

function handleRegister(
  ws: WsLike,
  name: string,
  projectPath: string,
  instanceId: string | undefined,
  deps: Readonly<WsDeps>,
  identity: { agent?: string; wakePane?: string; tmuxSocket?: string; conversationId?: string; host?: string; swarm: string; requestedSwarm?: string; ws: WsLike },
  exact = false,
  reserved?: (name: string) => boolean,
  role?: string,
  movedFromSwarm?: string,
  strictLeases = false,
  leaseReclaim?: LeaseReclaimContext,
): void {
  const sendCb = (msg: string) => ws.send(msg)
  ws.data.instanceId = instanceId
  const actualName = deps.sessions.registerSession(
    sendCb,
    name,
    projectPath,
    instanceId,
    reserved ?? (n => !!deps.inboxes?.target(n)),
    { ...identity, lastPongAt: () => ws.data.appSeenAt ?? ws.data.lastPongAt },
    exact,
    strictLeases,
    leaseReclaim,
  )
  ws.data.sessionName = actualName
  if (movedFromSwarm && actualName === name) {
    performSwarmMove(deps, actualName, movedFromSwarm, identity.swarm)
  }
  deps.swarmJournal?.set(actualName, identity.swarm, holderKey(identity.host, instanceId))
  deps.subs?.reclaim(actualName, instanceId, identity.host)
  deps.onRegisterPruneSubs?.(actualName, identity.swarm)
  ws.data.sendCallback = sendCb
  if (!deps.swarmConfig?.isConfigured() || identity.swarm === DEFAULT_SWARM) {
    deps.history.record(actualName, projectPath)
  }
  logLifecycle(deps, ws, 'register', 'registered')

  const warning = role === 'master' && !deps.swarmConfig?.isCandidate(actualName, identity.swarm)
    ? 'not_master_candidate' : undefined
  const response: WsRegistered = {
    type: 'registered',
    name: actualName,
    reclaimOnly: true,
    swarm: identity.swarm,
    defaultSessions: deps.swarmConfig?.getDefaultSessions() ?? ['agents'],
    ...(deps.swarmConfig?.isConfigured() && { swarmConfigured: true }),
    ...(warning && { warning }),
  }
  ws.send(JSON.stringify(response))
  deps.onSessionChange?.()
  releaseHeldPosts(actualName)
}

function handleDeregister(ws: WsLike, deps: Readonly<WsDeps>): void {
  purgePermissionPromptsForWs(ws)
  if (ws.data.sessionName) {
    const name = ws.data.sessionName
    logLifecycle(deps, ws, 'deregister', 'client_requested')
    try {
      deps.sessions.deregisterSession(name)
    } catch {}
    pullSessions.delete(name)
    offlineDirectChannel(deps, name)
    cleanupJournalEntry(deps, name)
    ws.data.sessionName = null
    ws.data.sendCallback = null
    deps.onSessionChange?.()
  }
}

function handleRename(ws: WsLike, newName: string, deps: Readonly<WsDeps>, requestId?: string): void {
  const oldName = ws.data.sessionName
  if (!oldName || !ws.data.sendCallback || !deps.sessions.ownsSender(oldName, ws.data.sendCallback)) {
    sendOperationError(ws, requestId, 'Cannot rename: not registered')
    return
  }
  const swarm = deps.sessions.getSwarm(oldName) ?? DEFAULT_SWARM
  if (deps.coordinator?.election.registeredConnection(ws.data) || deps.swarmConfig?.isCandidate(oldName, swarm)) {
    sendOperationError(ws, requestId, 'cannot_rename_master_candidate')
    return
  }
  const holder = holderKey(ws.data.legacyHost, ws.data.instanceId)
  const conv = deps.conversations?.get(oldName) ?? null
  const actualName = deps.sessions.renameSession(
    oldName,
    newName,
    candidate => !!deps.inboxes?.target(candidate) || protectedRenameAlias(deps, candidate) || isSwarmCollision(deps, candidate, swarm, holder),
    candidate => {
      const prevEntry = deps.swarmJournal?.get(candidate)
      if (prevEntry && prevEntry.swarm !== swarm && holder && prevEntry.holder === holder) {
        performSwarmMove(deps, candidate, prevEntry.swarm, swarm)
      }
      deps.inboxes?.renameLegacy(oldName, candidate, conv)
    },
  )
  deps.subs?.rename(oldName, actualName)
  deps.agentChannels?.rename(oldName, actualName, Date.now(), actualName === newName)
  if (pullSessions.delete(oldName)) pullSessions.add(actualName)
  if (conv) deps.conversations?.set(actualName, conv)
  deps.swarmJournal?.set(actualName, swarm, holder)
  if (actualName !== oldName) cleanupJournalEntry(deps, oldName)
  ws.data.sessionName = actualName
  renamePermissionPrompts(oldName, actualName)
  if (actualName !== oldName) {
    ws.data.renamed = true
    observeDirectChannel(deps, { name: actualName, kind: deps.sessions.registeredIdentity(actualName)?.agent ?? (oldName.includes('@') ? oldName.split('@')[0] : undefined), host: ws.data.legacyHost, swarm }, actualName !== newName)
  }
  logLifecycle(deps, ws, 'rename', `renamed_from:${oldName}`)

  const response: WsRenamed = { type: 'renamed', oldName, newName: actualName, ...(requestId && { requestId }) }
  ws.send(JSON.stringify(response))
}

async function handleReply(ws: WsLike, text: string, replyTo: string | undefined, files: DiscordFile[], deps: Readonly<WsDeps>, explicitChatId?: string, requestId?: string, sender?: Target): Promise<void> {
  const sessionName = ws.data.sessionName
  if (!sessionName) {
    sendOperationError(ws, requestId, 'Cannot reply: not registered')
    return
  }
  const mySwarm = callerSwarm(deps, sessionName)
  let chatId = explicitChatId
  if (!chatId) {
    if (deps.swarmConfig?.isConfigured() && mySwarm !== DEFAULT_SWARM) {
      if (!deps.swarmChannels?.isSwarmReady(mySwarm)) {
        sendOperationError(ws, requestId, 'swarm_not_ready')
        return
      }
      chatId = swarmHumanId(deps, mySwarm)
    } else {
      chatId = deps.chatId() ?? undefined
    }
  }
  if (!chatId) {
    if (requestId) sendOperationError(ws, requestId, 'No active Discord chat')
    return
  }

  const swarmCheck = await assertChannelInSwarm(deps, sessionName, chatId)
  if (!swarmCheck.ok) { sendOperationError(ws, requestId, swarmCheck.error); return }
  if (swarmCheck.bridge) { sendOperationError(ws, requestId, SEED_BRIDGE_DISPLAY_ONLY_ERROR); return }

  const restriction = agentPostError(deps, chatId, sessionName)
  if (restriction) { sendOperationError(ws, requestId, restriction); return }
  if (!canAccessDirectChannel(ws, deps, chatId, requestId, sender)) return
  const activeChat = !directChannelOwner(deps, chatId) && chatId === deps.chatId() && mySwarm === DEFAULT_SWARM
  const activityTerm = coordinatorTerm(deps, ws)
  const sends: Promise<boolean>[] = []
  if (activeChat && deps.sessions.getActive() !== sessionName) {
    const count = deps.sessions.bufferReply(sessionName, text)
    sends.push(sendToDiscord(deps.client, chatId, `[${sessionName} 📪] ${count} new message${count === 1 ? '' : 's'}`))
  } else {
    const chunks = chunk(`[${sessionName}] ${text}`, deps.chunkLimit, deps.chunkMode)
    for (const [index, content] of chunks.entries()) {
      const shouldReplyTo = activeChat
        ? deps.replyToMode === 'all' || (deps.replyToMode === 'first' && index === 0)
        : index === 0
      sends.push(sendToDiscord(deps.client, chatId, content, shouldReplyTo ? replyTo : undefined, index === 0 ? files : undefined))
    }
    if (activeChat) deps.onReply?.(chatId)
  }
  if (!requestId) return
  const sent = (await Promise.all(sends)).every(Boolean)
  if (sent && activityTerm !== undefined) coordinatorActivity(deps, ws, activityTerm)
  sendToolResult(ws, requestId, sent, sent ? '{}' : 'discord_unavailable')
}

function handleReact(ws: WsLike, chatId: string, messageId: string, emoji: string, deps: Readonly<WsDeps>, requestId?: string): void {
  // Fire-and-forget (or request/response when requestId is given)
  void (async () => {
    try {
      const actor = ws.data.sessionName
      if (deps.swarmConfig?.isConfigured()) {
        if (!actor) { sendOperationError(ws, requestId, 'not registered'); return }
        const swarmCheck = await assertChannelInSwarm(deps, actor, chatId)
        if (!swarmCheck.ok) { sendOperationError(ws, requestId, swarmCheck.error); return }
        if (swarmCheck.bridge) { sendOperationError(ws, requestId, SEED_BRIDGE_DISPLAY_ONLY_ERROR); return }
      }
      const ch = await fetchTextChannelOrNull(deps.client, chatId)
      if (!ch) {
        if (requestId) sendToolResult(ws, requestId, false, 'Channel not found or not text-based')
        return
      }
      const msg = await ch.messages.fetch(messageId)
      await msg.react(emoji)
      if (requestId) sendToolResult(ws, requestId, true, '{}')
    } catch (err: unknown) {
      const msg = err instanceof Error ? err.message : String(err)
      process.stderr.write(`discord: react failed: ${msg}\n`)
      if (requestId) sendToolResult(ws, requestId, false, `React failed: ${msg}`)
    }
  })()
}

async function sendToDiscordAwait(client: Client, chatId: string, text: string, files?: readonly DiscordFile[], nonce?: string, canSend?: (channel: TextBasedChannel) => boolean): Promise<string | undefined> {
  try {
    const ch = await fetchTextChannelOrNull(client, chatId)
    if (!ch || !('send' in ch) || (canSend && !canSend(ch))) return undefined
    const sent = await ch.send({ content: text, ...(files?.length && { files: [...files] }), ...(nonce && { nonce, enforceNonce: true }) })
    noteSent(sent.id)
    return sent.id
  } catch {
    process.stderr.write('discord: bus mirror unavailable\n')
    return undefined
  }
}

async function sendToDiscord(client: Client, chatId: string, text: string, replyTo?: string, files?: readonly DiscordFile[], suppressMentions = false): Promise<boolean> {
  try {
    const ch = await fetchTextChannelOrNull(client, chatId)
    if (!ch || !('send' in ch)) return false
    const sent = await ch.send({
      content: text,
      ...(files?.length && { files: [...files] }),
      ...(replyTo && { reply: { messageReference: replyTo, failIfNotExists: false } }),
      ...(suppressMentions && { allowedMentions: { parse: [] } }),
    })
    noteSent(sent.id)
    return true
  } catch (err: unknown) {
    process.stderr.write(`discord: send failed: ${err instanceof Error ? err.message : String(err)}\n`)
    return false
  }
}

function handleEditMessage(ws: WsLike, requestId: string, chatId: string, messageId: string, text: string, deps: Readonly<WsDeps>): void {
  // Fire-and-forget: edit message asynchronously and report result via WS tool result
  void (async () => {
    try {
      if (deps.swarmConfig?.isConfigured()) {
        const actor = ws.data.sessionName
        if (!actor) { sendToolResult(ws, requestId, false, 'not registered'); return }
        const swarmCheck = await assertChannelInSwarm(deps, actor, chatId)
        if (!swarmCheck.ok) { sendToolResult(ws, requestId, false, swarmCheck.error); return }
        if (swarmCheck.bridge) { sendToolResult(ws, requestId, false, SEED_BRIDGE_DISPLAY_ONLY_ERROR); return }
      }
      const ch = await fetchTextChannelOrNull(deps.client, chatId)
      if (!ch) {
        sendToolResult(ws, requestId, false, 'Channel not found or not text-based')
        return
      }
      const msg = await ch.messages.fetch(messageId)
      if (msg.author.id !== deps.client.user?.id) {
        sendToolResult(ws, requestId, false, 'Cannot edit messages from other users')
        return
      }
      await msg.edit(text)
      sendToolResult(ws, requestId, true, 'Message edited')
    } catch (err: unknown) {
      sendToolResult(ws, requestId, false, `Edit failed: ${err instanceof Error ? err.message : String(err)}`)
    }
  })()
}

function handleDownloadAttachment(ws: WsLike, requestId: string, chatId: string, messageId: string, deps: Readonly<WsDeps>): void {
  // Fire-and-forget: download attachments asynchronously and report result via WS tool result
  void (async () => {
    try {
      if (deps.swarmConfig?.isConfigured()) {
        const actor = ws.data.sessionName
        if (!actor) { sendToolResult(ws, requestId, false, 'not registered'); return }
        const swarmCheck = await assertChannelInSwarm(deps, actor, chatId)
        if (!swarmCheck.ok) { sendToolResult(ws, requestId, false, swarmCheck.error); return }
      }
      const ch = await fetchTextChannelOrNull(deps.client, chatId)
      if (!ch) {
        sendToolResult(ws, requestId, false, 'Channel not found or not text-based')
        return
      }
      const msg = await ch.messages.fetch(messageId)
      if (msg.attachments.size === 0) {
        sendToolResult(ws, requestId, false, 'No attachments on this message')
        return
      }

      // The router is remote: return the bytes; the client writes them to ITS local inbox.
      const files: Array<{ name: string; size: number; data?: string; error?: string }> = []
      let total = 0
      for (const att of msg.attachments.values()) {
        const safeName = `${att.id}_${(att.name ?? att.id).replace(/[^a-zA-Z0-9._-]/g, '_')}`
        if (att.size > MAX_DOWNLOAD_BYTES || total + att.size > MAX_DOWNLOAD_TOTAL) {
          files.push({ name: safeName, size: att.size, error: `too large to relay (${Math.round(att.size / 1048576)} MB); open in Discord: ${att.url}` })
          continue
        }
        const resp = await fetch(att.url)
        if (!resp.ok) { files.push({ name: safeName, size: att.size, error: `HTTP ${resp.status}` }); continue }
        const buf = Buffer.from(await resp.arrayBuffer())
        total += buf.length
        files.push({ name: safeName, size: buf.length, data: buf.toString('base64') })
      }
      sendToolResult(ws, requestId, true, JSON.stringify(files))
    } catch (err: unknown) {
      sendToolResult(ws, requestId, false, `Download failed: ${err instanceof Error ? err.message : String(err)}`)
    }
  })()
}

function handleFetchMessages(ws: WsLike, requestId: string, channelRef: string, limit: number | undefined, deps: Readonly<WsDeps>, requestedSwarm?: string, sender?: Target): void {
  // Fire-and-forget: fetch messages asynchronously and report result via WS tool result
  void (async () => {
    try {
      const actor = ws.data.sessionName
      let targetSwarm = DEFAULT_SWARM
      if (deps.swarmConfig?.isConfigured()) {
        if (!actor) { sendToolResult(ws, requestId, false, 'not registered'); return }
        const req = resolveRequestedSwarm(deps, actor, requestedSwarm)
        if (!req.ok) { sendToolResult(ws, requestId, false, req.error); return }
        targetSwarm = req.swarm
      }
      let channelId = channelRef
      if (deps.channelOps) {
        const resolved = await deps.channelOps.resolve(channelRef, targetSwarm).catch(() => null)
        if (resolved) channelId = resolved.id
      }
      if (deps.swarmConfig?.isConfigured() && actor) {
        const swarmCheck = await assertChannelInSwarm(deps, actor, channelId)
        if (!swarmCheck.ok) { sendToolResult(ws, requestId, false, swarmCheck.error); return }
        if (requestedSwarm && swarmCheck.swarm !== targetSwarm && !swarmCheck.dm) {
          reportSeedFault(deps, 'cross_swarm', callerSwarm(deps, actor), `${actor} fetchMessages swarm mismatch (${targetSwarm} vs ${swarmCheck.swarm})`)
          sendToolResult(ws, requestId, false, 'cross_swarm')
          return
        }
      }
      if (!canAccessDirectChannel(ws, deps, channelId, requestId, sender)) return
      const ch = await fetchTextChannelOrNull(deps.client, channelId)
      if (!ch) {
        sendToolResult(ws, requestId, false, 'Channel not found or not text-based')
        return
      }
      const messages = await ch.messages.fetch({ limit: Math.min(limit ?? 20, 100) })
      const result = messages.map(m => ({
        id: m.id,
        author: m.author.username,
        content: m.content,
        timestamp: m.createdAt.toISOString(),
        attachments: m.attachments.map(a => ({ name: a.name, url: a.url, size: a.size })),
      }))
      sendToolResult(ws, requestId, true, JSON.stringify(result))
    } catch (err: unknown) {
      sendToolResult(ws, requestId, false, `Fetch failed: ${err instanceof Error ? err.message : String(err)}`)
    }
  })()
}

function handleAskUser(
  ws: WsLike,
  requestId: string,
  chatId: string,
  question: string,
  options: WsAskUser['options'],
  deps: Readonly<WsDeps>,
): void {
  // Fire-and-forget: ask user asynchronously via Discord components and report result via WS tool result
  void (async () => {
    try {
      if (deps.swarmConfig?.isConfigured()) {
        const actor = ws.data.sessionName
        if (!actor) { sendToolResult(ws, requestId, false, 'not registered'); return }
        const swarmCheck = await assertChannelInSwarm(deps, actor, chatId)
        if (!swarmCheck.ok) { sendToolResult(ws, requestId, false, swarmCheck.error); return }
        if (swarmCheck.bridge) { sendToolResult(ws, requestId, false, SEED_BRIDGE_DISPLAY_ONLY_ERROR); return }
      }
      const ch = await fetchTextChannelOrNull(deps.client, chatId)
      if (!ch || !('send' in ch)) {
        sendToolResult(ws, requestId, false, 'Channel not found or not sendable')
        return
      }

      const sessionName = ws.data.sessionName ?? 'unknown'

      if (options.length <= 5) {
        await askWithButtons(ch, ws, requestId, sessionName, question, options)
      } else {
        await askWithSelectMenu(ch, ws, requestId, sessionName, question, options)
      }
    } catch (err: unknown) {
      sendToolResult(ws, requestId, false, `Ask failed: ${err instanceof Error ? err.message : String(err)}`)
    }
  })()
}

async function askWithButtons(
  ch: { send: Function },
  ws: WsLike,
  requestId: string,
  sessionName: string,
  question: string,
  options: WsAskUser['options'],
): Promise<void> {
  const row = new ActionRowBuilder<ButtonBuilder>()
  for (const opt of options) {
    row.addComponents(
      new ButtonBuilder()
        .setCustomId(`ask_${requestId}_${opt.value}`)
        .setLabel(opt.label.slice(0, 80))
        .setStyle(ButtonStyle.Primary),
    )
  }

  const sent = await (ch as unknown as { send(opts: unknown): Promise<{ id: string; awaitMessageComponent(opts: unknown): Promise<{ customId: string; update(opts: unknown): Promise<void> }>; edit(opts: unknown): Promise<void> }> }).send({
    content: `**[${sessionName}]** ${question}`,
    components: [row],
  })
  noteSent(sent.id)

  try {
    const interaction = await sent.awaitMessageComponent({
      componentType: ComponentType.Button,
      time: 300_000,
    })

    const selectedValue = interaction.customId.replace(`ask_${requestId}_`, '')
    const selectedOption = options.find(o => o.value === selectedValue)

    await interaction.update({
      content: `**[${sessionName}]** ${question}\n\n> Selected: **${selectedOption?.label ?? selectedValue}**`,
      components: [],
    })

    sendToolResult(ws, requestId, true, JSON.stringify({
      value: selectedValue,
      label: selectedOption?.label ?? selectedValue,
    }))
  } catch {
    // Timeout -- disable buttons
    await sent.edit({ content: `**[${sessionName}]** ${question}\n\n> *(timed out)*`, components: [] }).catch(() => {})
    sendToolResult(ws, requestId, false, 'Selection timed out (5 min)')
  }
}

async function askWithSelectMenu(
  ch: { send: Function },
  ws: WsLike,
  requestId: string,
  sessionName: string,
  question: string,
  options: WsAskUser['options'],
): Promise<void> {
  const select = new StringSelectMenuBuilder()
    .setCustomId(`ask_${requestId}`)
    .setPlaceholder('Choose an option...')

  for (const opt of options.slice(0, 25)) {
    select.addOptions({
      label: opt.label.slice(0, 100),
      description: opt.description?.slice(0, 100),
      value: opt.value.slice(0, 100),
    })
  }

  const row = new ActionRowBuilder<StringSelectMenuBuilder>().addComponents(select)

  const sent = await (ch as unknown as { send(opts: unknown): Promise<{ id: string; awaitMessageComponent(opts: unknown): Promise<{ values: string[]; update(opts: unknown): Promise<void> }>; edit(opts: unknown): Promise<void> }> }).send({
    content: `**[${sessionName}]** ${question}`,
    components: [row],
  })
  noteSent(sent.id)

  try {
    const interaction = await sent.awaitMessageComponent({
      componentType: ComponentType.StringSelect,
      time: 300_000,
    })

    const selectedValue = interaction.values[0]
    const selectedOption = options.find(o => o.value === selectedValue)

    await interaction.update({
      content: `**[${sessionName}]** ${question}\n\n> Selected: **${selectedOption?.label ?? selectedValue}**`,
      components: [],
    })

    sendToolResult(ws, requestId, true, JSON.stringify({
      value: selectedValue,
      label: selectedOption?.label ?? selectedValue,
    }))
  } catch {
    await sent.edit({ content: `**[${sessionName}]** ${question}\n\n> *(timed out)*`, components: [] }).catch(() => {})
    sendToolResult(ws, requestId, false, 'Selection timed out (5 min)')
  }
}

interface PendingPermission {
  readonly ws: WsLike
  readonly requestId: string
  sessionName: string
  readonly timeout: ReturnType<typeof setTimeout>
}

interface HeldPermission {
  readonly ws: WsLike
  readonly requestId: string
  sessionName: string
  readonly swarm: string
  readonly toolName: string
  readonly description: string
  readonly inputPreview: string
  readonly deps: Readonly<WsDeps>
  readonly timer: ReturnType<typeof setTimeout>
}

/** Map of router-minted promptId → pending prompt metadata so verdicts route cleanly without collisions (impl-plan-v2 #31-2). */
const pendingPermissions = new Map<string, PendingPermission>()

/** Prompts held in memory while a configured `<swarm>:human` channel is still being provisioned (bounded by min(30s, socket close)). */
const heldPermissions = new Set<HeldPermission>()

function purgePermissionPromptsForWs(ws: WsLike): void {
  for (const [promptId, entry] of pendingPermissions) {
    if (entry.ws === ws || entry.ws.data === ws.data) {
      clearTimeout(entry.timeout)
      pendingPermissions.delete(promptId)
    }
  }
  for (const held of [...heldPermissions]) {
    if (held.ws === ws || held.ws.data === ws.data) {
      clearTimeout(held.timer)
      heldPermissions.delete(held)
    }
  }
}

function purgePermissionPromptsForSession(name: string): void {
  for (const [promptId, entry] of pendingPermissions) {
    if (entry.sessionName === name) {
      clearTimeout(entry.timeout)
      pendingPermissions.delete(promptId)
    }
  }
  for (const held of [...heldPermissions]) {
    if (held.sessionName === name) {
      clearTimeout(held.timer)
      heldPermissions.delete(held)
    }
  }
}

function renamePermissionPrompts(oldName: string, newName: string): void {
  if (oldName === newName) return
  for (const entry of pendingPermissions.values()) {
    if (entry.sessionName === oldName) entry.sessionName = newName
  }
  for (const held of heldPermissions) {
    if (held.sessionName === oldName) held.sessionName = newName
  }
}

function sendPermissionDeny(ws: WsLike, requestId: string, reason: string): void {
  const verdict: WsPermissionVerdict = { type: 'permissionVerdict', requestId, behavior: 'deny', reason }
  try { ws.send(JSON.stringify(verdict)) } catch {}
}

function dispatchPermissionPrompt(
  ws: WsLike,
  requestId: string,
  sessionName: string,
  toolName: string,
  description: string,
  inputPreview: string,
  chatId: string,
  isNonDefaultConfigured: boolean,
  deps: Readonly<WsDeps>,
): void {
  const promptId = randomUUID().replace(/-/g, '').slice(0, 16)
  const timeout = setTimeout(() => {
    pendingPermissions.delete(promptId)
  }, 300_000)
  pendingPermissions.set(promptId, { ws, requestId, sessionName, timeout })

  // Fire-and-forget: send permission prompt to Discord asynchronously
  void (async () => {
    try {
      if (deps.swarmConfig?.isConfigured() && ws.data.sessionName) {
        const swarmCheck = await assertChannelInSwarm(deps, ws.data.sessionName, chatId)
        if (!swarmCheck.ok) {
          const entry = pendingPermissions.get(promptId)
          if (entry) { clearTimeout(entry.timeout); pendingPermissions.delete(promptId) }
          if (isNonDefaultConfigured) sendPermissionDeny(ws, requestId, swarmCheck.error)
          return
        }
      }
      if (!pendingPermissions.has(promptId)) return
      const ch = await fetchTextChannelOrNull(deps.client, chatId)
      if (!pendingPermissions.has(promptId)) return
      if (!ch || !('send' in ch)) {
        const entry = pendingPermissions.get(promptId)
        if (entry) { clearTimeout(entry.timeout); pendingPermissions.delete(promptId) }
        if (isNonDefaultConfigured) sendPermissionDeny(ws, requestId, 'channel_unavailable')
        return
      }

      // Truncate input preview for Discord
      const preview = inputPreview.length > 800 ? inputPreview.slice(0, 800) + '...' : inputPreview

      const row = new ActionRowBuilder<ButtonBuilder>()
      row.addComponents(
        new ButtonBuilder()
          .setCustomId(`perm_yes_${promptId}`)
          .setLabel(`yes ${requestId}`)
          .setStyle(ButtonStyle.Success),
        new ButtonBuilder()
          .setCustomId(`perm_no_${promptId}`)
          .setLabel(`no ${requestId}`)
          .setStyle(ButtonStyle.Danger),
      )

      const content = [
        `**[${sessionName}] Permission Request**`,
        `**Tool:** \`${toolName}\``,
        `**Description:** ${description}`,
        `\`\`\`\n${preview}\n\`\`\``,
      ].join('\n')

      const sent = await ch.send({ content, components: [row] })
      noteSent(sent.id)
    } catch (err: unknown) {
      process.stderr.write(`discord: permission request send failed: ${err instanceof Error ? err.message : String(err)}\n`)
      const entry = pendingPermissions.get(promptId)
      if (entry) { clearTimeout(entry.timeout); pendingPermissions.delete(promptId) }
      if (isNonDefaultConfigured) sendPermissionDeny(ws, requestId, 'send_failed')
    }
  })()
}

/** Flush any permission prompts held in memory while `<swarm>:human` was provisioning (impl-plan-v2 #31-2). */
export function flushHeldPermissionsForSwarm(swarm: string): void {
  for (const held of [...heldPermissions]) {
    if (held.swarm !== swarm) continue
    if (!held.deps.swarmChannels?.isSwarmReady(swarm)) continue
    const chatId = swarmHumanId(held.deps, swarm)
    if (!chatId) continue
    clearTimeout(held.timer)
    heldPermissions.delete(held)
    const cur = held.ws.data.sessionName
    if (!cur) continue
    if (callerSwarm(held.deps, cur) !== swarm) {
      sendPermissionDeny(held.ws, held.requestId, 'cross_swarm')
      continue
    }
    dispatchPermissionPrompt(
      held.ws,
      held.requestId,
      cur,
      held.toolName,
      held.description,
      held.inputPreview,
      chatId,
      true,
      held.deps,
    )
  }
}

function handlePermissionRequest(
  ws: WsLike,
  requestId: string,
  toolName: string,
  description: string,
  inputPreview: string,
  deps: Readonly<WsDeps>,
): void {
  const sessionName = ws.data.sessionName ?? 'unknown'
  const mySwarm = ws.data.sessionName ? callerSwarm(deps, ws.data.sessionName) : DEFAULT_SWARM
  const isNonDefaultConfigured = Boolean(deps.swarmConfig?.isConfigured() && mySwarm !== DEFAULT_SWARM)

  let chatId: string | null | undefined
  if (isNonDefaultConfigured) {
    const ready = Boolean(deps.swarmChannels?.isSwarmReady(mySwarm))
    chatId = ready ? swarmHumanId(deps, mySwarm) : undefined
    if (!chatId) {
      // Hold in memory for up to min(30s, socket close) while <swarm>:human is provisioning, then deny('swarm_not_ready').
      const holdMs = deps.permissionHoldMs ?? 30_000
      const held: HeldPermission = {
        ws,
        requestId,
        sessionName,
        swarm: mySwarm,
        toolName,
        description,
        inputPreview,
        deps,
        timer: setTimeout(() => {
          if (!heldPermissions.delete(held)) return
          sendPermissionDeny(ws, requestId, 'swarm_not_ready')
        }, holdMs),
      }
      heldPermissions.add(held)
      return
    }
  } else {
    chatId = deps.chatId()
    // Without config (or in default swarm), keep today's silent return when no chat is active (B2).
    if (!chatId) return
  }

  dispatchPermissionPrompt(ws, requestId, sessionName, toolName, description, inputPreview, chatId, isNonDefaultConfigured, deps)
}

/** Handle a button click for a permission request. Honoured only when `userId` is in `allowFrom` (if given, §10.5). */
export function handlePermissionButton(customId: string, userId?: string, allowFrom?: readonly string[]): boolean {
  if (allowFrom !== undefined && (!userId || !allowFrom.includes(userId))) return false
  const yesMatch = customId.match(/^perm_yes_(.+)$/)
  const noMatch = customId.match(/^perm_no_(.+)$/)

  const promptId = yesMatch?.[1] ?? noMatch?.[1]
  if (!promptId) return false

  const behavior: 'allow' | 'deny' = yesMatch ? 'allow' : 'deny'
  const entry = pendingPermissions.get(promptId)
  if (!entry) return false

  // Delete pending record BEFORE ws.send so a throwing or closed socket never leaks or double-delivers (#31-2).
  pendingPermissions.delete(promptId)
  clearTimeout(entry.timeout)
  const verdict: WsPermissionVerdict = { type: 'permissionVerdict', requestId: entry.requestId, behavior }
  try {
    entry.ws.send(JSON.stringify(verdict))
  } catch {
    return false
  }
  return true
}

function sendToolResult(ws: WsLike, requestId: string, success: boolean, data: string): void {
  const response: WsToolResult = { type: 'toolResult', requestId, success, data }
  ws.send(JSON.stringify(response))
}

/** Type guard: checks that `obj[key]` exists and is a string. */
function hasString<K extends string>(obj: unknown, key: K): obj is Record<K, string> {
  return typeof obj === 'object' && obj !== null && typeof (obj as Record<string, unknown>)[key] === 'string'
}

function sendOperationError(ws: WsLike, requestId: string | undefined, message: string): void {
  if (requestId) sendToolResult(ws, requestId, false, message)
  else sendError(ws, message)
}

function sendError(ws: WsLike, message: string): void {
  const response: WsError = { type: 'error', message }
  ws.send(JSON.stringify(response))
}

// ============================================================
// Agent bus — agent <-> agent messaging through one Discord channel
// ============================================================

const busPostTimes = new Map<string, number[]>()
/** Tests share one process. Production never calls this. */
export function resetBusRateLimit(): void { busPostTimes.clear() }
const HUMAN_TARGETS = new Set(['human', 'admin', 'user', 'me'])
const HUMAN_CHANNEL_POST_ERROR = 'Only posts to=human can use #human-questions. Use the topic channel or #general.'

function agentPostError(deps: Readonly<WsDeps>, channel: string, from: string, to?: string): string | undefined {
  const recipient = to?.toLowerCase()
  const core = deps.swarmChannels?.isSwarmCoreChannel(channel)
  if (core?.role === 'bridge') return SEED_BRIDGE_DISPLAY_ONLY_ERROR
  if ((channel === deps.humanChannelId || core?.role === 'human') && recipient !== 'human') return HUMAN_CHANNEL_POST_ERROR
  const owner = directChannelOwner(deps, channel)
  if (owner && (owner !== from || (recipient && !HUMAN_TARGETS.has(recipient)))) {
    return 'This direct channel is reserved for its owner and the human. Use the topic channel or #general.'
  }
  return undefined
}

function canAccessDirectChannel(ws: WsLike, deps: Readonly<WsDeps>, channel: string, requestId?: string, sender?: Target): boolean {
  const owner = directChannelOwner(deps, channel)
  if (!owner) return true
  const current = sender
    ? deps.inboxes && nativeConnection(deps.inboxes, sender)
    : ws.data.sendCallback && deps.sessions.ownsSender(owner, ws.data.sendCallback)
  if (current && owner === ws.data.sessionName) return true
  sendOperationError(ws, requestId, 'This direct channel is reserved for its owner and the human. Use the topic channel or #general.')
  return false
}

/** Parse channelId=session pairs. Keep repeated IDs so several homes can share a channel. */
export function parseChannelAssignments(raw?: string): Array<[channel: string, name: string]> {
  const assignments: Array<[string, string]> = []
  for (const pair of (raw ?? '').split(',')) {
    const [channel, name] = pair.split('=').map(value => value.trim())
    if (channel && name) assignments.push([channel, name])
  }
  return assignments
}

function homeChannelFor(deps: Readonly<WsDeps>, name: string, generalId: string): string | undefined {
  const homes = deps.homeChannels
  const exact = homes?.get(name)
  if (exact) return exact === generalId ? undefined : exact
  let best: string | undefined
  let longest = -1
  for (const [pattern, channel] of homes ?? []) {
    const length = pattern.length - 1
    if (!pattern.endsWith('*') || length <= longest || !name.startsWith(pattern.slice(0, -1))) continue
    best = channel
    longest = length
  }
  return best === generalId ? undefined : best
}

/**
 * Post `[from → to] text` to the bus channel (so humans see the conversation).
 * `to` must be an exact session name. Omitting it mirrors the message and wakes nobody.
 * `to=all` or `to=@all:synthesis` is an explicit fan-out.
 */
export function handleBusPost(ws: WsLike, text: string, to: string | undefined, deps: Readonly<WsDeps>, files?: DiscordFile[], publish?: { requestId?: string; publish_id?: string; swarm?: string }, sender?: Target, useHome = true): void {
  const from = ws.data.sessionName
  if (!from) {
    sendOperationError(ws, publish?.requestId, 'Cannot post to bus: not registered')
    return
  }
  if (!deps.swarmConfig?.isConfigured()) {
    if (!deps.busChannelId) {
      sendOperationError(ws, publish?.requestId, 'Agent bus disabled: router has no DISCORD_BUS_CHANNEL')
      return
    }
    postToChannel(ws, deps.busChannelId, undefined, text, to, deps, files, publish, sender, DEFAULT_SWARM,
      useHome ? homeChannelFor(deps, from, deps.busChannelId) : undefined)
    return
  }
  let targetSwarm = callerSwarm(deps, from)
  if (publish?.swarm !== undefined && publish.swarm !== '') {
    const req = resolveRequestedSwarm(deps, from, publish.swarm)
    if (!req.ok) { sendOperationError(ws, publish?.requestId, req.error); return }
    targetSwarm = req.swarm
  } else if (isCrossSwarm(deps, from) && typeof to === 'string') {
    const low = to.toLowerCase()
    const special = HUMAN_TARGETS.has(low) || low === 'subscribers' || /^(?:@)?all(?::(synthesis|independent))?$/.test(low)
    if (!special) {
      // Cross-swarm bus_post(to=X) with no swarm uses X's swarm (§10.6).
      const targetKnown = knownSwarm(deps, to)
      if (targetKnown) targetSwarm = targetKnown
    }
  }
  if (targetSwarm !== DEFAULT_SWARM && deps.swarmChannels && !deps.swarmChannels.isSwarmReady(targetSwarm)) {
    sendOperationError(ws, publish?.requestId, 'swarm_not_ready')
    return
  }
  const generalId = swarmGeneralId(deps, targetSwarm)
  if (!generalId) {
    sendOperationError(ws, publish?.requestId, targetSwarm === DEFAULT_SWARM ? 'Agent bus disabled: router has no DISCORD_BUS_CHANNEL' : 'swarm_not_ready')
    return
  }
  postToChannel(ws, generalId, undefined, text, to, deps, files, publish, sender, targetSwarm,
    useHome ? homeChannelFor(deps, from, generalId) : undefined)
}

export function channelSubscribers(deps: Readonly<WsDeps>, channelId: string): string[] {
  if (deps.swarmChannels?.isSwarmCoreChannel(channelId)?.role === 'bridge') return []
  const direct = directChannelOwner(deps, channelId)
  if (direct) return [direct]
  const subs = deps.subs
  if (!subs) return []
  const inboxes = deps.inboxes
  const names = subs.subscribers(channelId).filter(name => !inboxes?.target(name))
  let combined: string[]
  if (!inboxes) {
    combined = names
  } else {
    const keys = new Set(subs.nativeSubscribers(channelId))
    if (!keys.size) {
      combined = names
    } else {
      const aliases = new Map<string, { name: string; live: boolean }>()
      for (const name of inboxes.names()) {
        const target = inboxes.target(name)
        if (!target) continue
        const key = identityKey(target)
        if (!keys.has(key)) continue
        const previous = aliases.get(key)
        if (previous?.live) continue
        const live = !!nativeConnection(inboxes, target)
        if (!previous || live) aliases.set(key, { name, live })
      }
      combined = [...names, ...[...aliases.values()].map(alias => alias.name)]
    }
  }
  if (!deps.swarmConfig?.isConfigured() || !deps.swarmChannels) return combined
  const cls = deps.swarmChannels.classifyChannel(channelId)
  if (cls.kind !== 'swarm') return []
  const members = new Set(swarmMembers(deps, cls.swarm))
  // Intersect fan-out with swarmMembers(channelSwarm) + crossSwarm (§4).
  return combined.filter(n => members.has(n) || isCrossSwarm(deps, n))
}

/** Sessions that receive untargeted traffic in a channel: swarmMembers for general/human, else scoped subscribers (§4, §10.6). */
function audience(channelId: string, deps: Readonly<WsDeps>): string[] {
  if (!deps.swarmConfig?.isConfigured()) {
    const live = allNames(deps)
    if (channelId === deps.busChannelId || channelId === deps.humanChannelId) return live
    const subs = new Set(channelSubscribers(deps, channelId))
    return live.filter(n => subs.has(n))
  }
  const core = deps.swarmChannels?.isSwarmCoreChannel(channelId)
  if (core?.role === 'bridge') return []
  if (core) return swarmMembers(deps, core.swarm)
  if (channelId === deps.busChannelId || channelId === deps.humanChannelId) return swarmMembers(deps, DEFAULT_SWARM)
  const live = allNames(deps)
  const subs = new Set(channelSubscribers(deps, channelId))
  return live.filter(n => subs.has(n))
}

async function handleChannelPost(ws: WsLike, msg: WsChannelPost, deps: Readonly<WsDeps>, files: DiscordFile[], sender?: Target): Promise<void> {
  const requestId = typeof msg.requestId === 'string' ? msg.requestId : undefined
  const caller = ws.data.sessionName
  if (!caller) { sendOperationError(ws, requestId, 'Cannot post: not registered'); return }
  let targetSwarm = DEFAULT_SWARM
  if (deps.swarmConfig?.isConfigured()) {
    const req = resolveRequestedSwarm(deps, caller, msg.swarm)
    if (!req.ok) { sendOperationError(ws, requestId, req.error); return }
    targetSwarm = req.swarm
  }
  const ch = deps.channelOps ? await deps.channelOps.resolve(msg.channel, targetSwarm).catch(() => null) : null
  if (!ch) { sendOperationError(ws, requestId, `Unknown channel "${msg.channel}" (use channel_list)`); return }
  const swarmCheck = await assertChannelInSwarm(deps, caller, ch.id)
  if (!swarmCheck.ok) { sendOperationError(ws, requestId, swarmCheck.error); return }
  if (swarmCheck.bridge) { sendOperationError(ws, requestId, SEED_BRIDGE_DISPLAY_ONLY_ERROR); return }
  if (msg.swarm && swarmCheck.swarm !== targetSwarm) {
    reportSeedFault(deps, 'cross_swarm', callerSwarm(deps, caller), `${caller} channel_post swarm mismatch (${targetSwarm} vs ${swarmCheck.swarm})`)
    sendOperationError(ws, requestId, 'cross_swarm')
    return
  }
  if (msg.answers !== undefined && swarmCheck.swarm !== callerSwarm(deps, caller)) {
    reportSeedFault(deps, 'cross_swarm', callerSwarm(deps, caller), `${caller} cross-swarm master answer in ${swarmCheck.swarm}`)
    sendOperationError(ws, requestId, 'cross_swarm')
    return
  }
  if (handleMasterAnswer(ws, msg, deps, sender)) return
  postToChannel(ws, ch.id, ch.name, msg.text, msg.to, deps, files, requestId ? { requestId, publish_id: msg.publish_id } : undefined, sender, swarmCheck.swarm)
}

interface MirrorDelivery {
  messageId?: string
  copyId?: string
  homeChannel?: string
}

const mirrorAttempts = new WeakMap<Inboxes, Map<string, {
  fingerprint: string
  result: Promise<MirrorDelivery>
}>>()

function mirrorFingerprint(text: string, files?: readonly DiscordFile[]): string {
  const hash = createHash('sha256').update(JSON.stringify([text, (files ?? []).map(file => [file.name, file.attachment.length])]))
  for (const file of files ?? []) hash.update(file.attachment)
  return hash.digest('hex')
}

function tryPublishMirror(
  deps: Readonly<WsDeps>, plan: PublishMirror, text: string, files: DiscordFile[] | undefined,
  attemptKey: string, rememberHome?: () => void,
): Promise<MirrorDelivery> {
  const inboxes = deps.inboxes
  let attempts = inboxes ? mirrorAttempts.get(inboxes) : undefined
  if (inboxes && !attempts) { attempts = new Map(); mirrorAttempts.set(inboxes, attempts) }
  const inFlight = attempts?.get(attemptKey)
  if (inFlight) {
    if (inFlight.fingerprint !== plan.fingerprint) return Promise.reject(new Error('publish_payload_mismatch'))
    return inFlight.result
  }

  const split = (origin: string) => chunk(`**[${plan.from} → ${plan.label}]**${origin} ${text}`, deps.chunkLimit, deps.chunkMode)
  const primaryChunks = plan.copyOnly ? [] : split(plan.origin)
  const copyChunks = plan.copy ? split(plan.copy.origin) : []
  // Leave room for sequential chunks, within the client's 30-second tool timeout.
  const budgetMs = Math.min(25_000, 2_000 * Math.max(1, primaryChunks.length, copyChunks.length))
  let expired = false
  let homeStarted = plan.homeStarted === true
  let pendingHomeFirst = false
  const keepHome = () => {
    if (homeStarted) return
    homeStarted = true
    try { rememberHome?.() } catch {
      process.stderr.write('discord: could not record home mirror progress\n')
    }
  }
  let deadline: ReturnType<typeof setTimeout> | undefined
  const delivered: MirrorDelivery = {}
  const timeout = new Promise<MirrorDelivery>(resolve => {
    deadline = setTimeout(() => {
      expired = true
      // A submitted first chunk may still be accepted after our deadline.
      if (pendingHomeFirst) keepHome()
      resolve({ ...delivered })
    }, budgetMs)
  })

  const send = async (where: string, chunks: readonly string[], kind: 'main' | 'copy' | 'home',
    beginHome?: () => boolean): Promise<string | undefined> => {
    let first: string | undefined
    for (const [index, content] of chunks.entries()) {
      if (expired) return
      const nonceParts = kind === 'main' ? [attemptKey, index] : [attemptKey, index, kind]
      const nonce = createHash('sha256').update(JSON.stringify(nonceParts)).digest('hex').slice(0, 25)
      const messageId = await sendToDiscordAwait(deps.client, where, content, index === 0 ? files : undefined, nonce,
        ch => {
          if (expired) return false
          if (kind !== 'home') return true
          return !ch.isDMBased?.() && (index !== 0 || beginHome?.() === true)
        })
      if (kind === 'home' && index === 0) {
        pendingHomeFirst = false
        if (messageId) keepHome()
      }
      if (!messageId) return
      first ??= messageId
    }
    return first
  }

  const sendPrimary = async () => {
    const home = plan.home
    if (home) {
      let fallbackStarted = false
      let timer: ReturnType<typeof setTimeout> | undefined
      const homeTimeout = new Promise<undefined>(resolve => {
        if (homeStarted) return
        // A submitted Discord send may succeed late, so only time out home preflight.
        timer = setTimeout(() => { fallbackStarted = true; resolve(undefined) }, 800)
      })
      const publishHome = async () => {
        if (agentPostError(deps, home.channel, plan.from, plan.label)) return
        const scoped = await assertChannelInSwarm(deps, plan.from, home.channel)
        if (!scoped.ok || scoped.swarm !== home.swarm || scoped.dm || scoped.bridge || fallbackStarted || expired) return
        return send(home.channel, primaryChunks, 'home', () => {
          if (fallbackStarted) return false
          clearTimeout(timer)
          pendingHomeFirst = true
          return true
        })
      }
      const messageId = await Promise.race([publishHome().catch(() => undefined), homeTimeout])
        .finally(() => clearTimeout(timer))
      if (messageId && !expired) {
        delivered.messageId = messageId
        delivered.homeChannel = home.channel
        return
      }
      if (homeStarted || expired) return
      process.stdout.write(JSON.stringify({ event: 'home_channel_fallback', from: plan.from, channel: home.channel }) + '\n')
    }
    delivered.messageId = await send(plan.where, primaryChunks, 'main')
  }
  const sends = plan.copyOnly ? [] : [sendPrimary()]
  if (plan.copy) sends.push(send(plan.copy.where, copyChunks, 'copy').then(id => { delivered.copyId = id }))
  const attempt = Promise.race([Promise.all(sends).then(() => delivered), timeout]).finally(() => {
    clearTimeout(deadline)
    attempts?.delete(attemptKey)
  })
  attempts?.set(attemptKey, { fingerprint: plan.fingerprint, result: attempt })
  return attempt
}

function resolveCrossSwarmMirror(
  deps: Readonly<WsDeps>,
  from: string,
  channelId: string,
  channelSwarm: string,
  toLabel: string,
  targets: readonly string[],
): { from: string; fromSwarm: string; toLabel: string; toSwarm: string } | null {
  if (!deps.swarmConfig?.isConfigured() || !deps.swarmConfig.hasSwarm(SEED_SWARM)) return null
  const existingBridge = deps.swarmChannels?.bridgeChannelId(SEED_SWARM)
  if (existingBridge && channelId === existingBridge) return null

  const fromSwarm = callerSwarm(deps, from)
  if (targets.length === 1) {
    const targetName = targets[0]!
    const targetSwarm = knownSwarm(deps, targetName) ?? DEFAULT_SWARM
    if (fromSwarm !== targetSwarm) {
      return { from, fromSwarm, toLabel: targetName, toSwarm: targetSwarm }
    }
  }
  if (fromSwarm !== channelSwarm) {
    return { from, fromSwarm, toLabel, toSwarm: channelSwarm }
  }
  if (targets.length > 1) {
    const foreignSwarms = [...new Set(
      targets
        .map(t => knownSwarm(deps, t) ?? DEFAULT_SWARM)
        .filter(s => s !== fromSwarm),
    )]
    if (foreignSwarms.length > 0) {
      return { from, fromSwarm, toLabel, toSwarm: foreignSwarms.join(',') }
    }
  }
  return null
}

async function mirrorToSeedBridge(
  deps: Readonly<WsDeps>,
  info: { from: string; fromSwarm: string; toLabel: string; toSwarm: string },
  text: string,
): Promise<void> {
  const bridgeId = deps.seedBridgeChannel
    ? await deps.seedBridgeChannel().catch(() => undefined)
    : deps.swarmChannels?.bridgeChannelId(SEED_SWARM)
  if (!bridgeId) return
  const header = `[${info.from} (${info.fromSwarm}) → ${info.toLabel} (${info.toSwarm})]`
  for (const part of chunk(`${header} ${text}`, deps.chunkLimit, deps.chunkMode)) {
    await sendToDiscord(deps.client, bridgeId, part, undefined, undefined, true)
  }
}

function postToChannel(ws: WsLike, channelId: string, channelName: string | undefined, text: string, to: string | undefined, deps: Readonly<WsDeps>, files?: DiscordFile[], publish?: { requestId?: string; publish_id?: string; swarm?: string }, sender?: Target, channelSwarm = DEFAULT_SWARM, home?: string): void {
  const from = ws.data.sessionName!
  const requestId = typeof publish?.requestId === 'string' ? publish.requestId : undefined
  const reply = (ok: boolean, data: string) => {
    try {
      if (requestId) sendToolResult(ws, requestId, ok, data)
      else if (!ok) sendError(ws, data)
      else if (publish) ws.send(JSON.stringify({ type: 'published', ...JSON.parse(data) }))
    } catch { /* A caller can retry with the same publish id. */ }
  }
  if (to !== undefined && typeof to !== 'string') { reply(false, 'invalid_target'); return }
  const restriction = agentPostError(deps, channelId, from, to)
  if (restriction) { reply(false, restriction); return }
  if (!canAccessDirectChannel(ws, deps, channelId, requestId, sender)) return
  const now = Date.now()
  const id = publish?.publish_id === undefined ? `pub_${now}_${randomUUID()}` : publish.publish_id
  if (typeof id !== 'string' || !id || id.length > 256) { reply(false, 'invalid_publish_id'); return }
  const key = JSON.stringify([sender ? identityKey(sender) : [from, deps.conversations?.get(from)], id])
  const inboxes = deps.inboxes
  const retry = inboxes?.publish(key, now)
  if (retry) {
    if (!retry.mirror) { reply(true, JSON.stringify(retry.result)); return }
    if (retry.mirror.fingerprint !== mirrorFingerprint(text, files)) {
      reply(false, 'publish_payload_mismatch')
      return
    }
    const retryRestriction = agentPostError(deps, retry.mirror.where, retry.mirror.from, retry.mirror.label)
    if (retryRestriction) { reply(false, retryRestriction); return }
    const mirror = retry.mirror
    const retryMirror = async () => {
      const copyOnly = mirror.copyOnly
      if (copyOnly && deps.humanInPlaceSwarms?.size) {
        // A pending copy may predate the policy. Check the stored origin even if the retry names another channel.
        const source = mirror.where === channelId ? { ok: true as const, swarm: channelSwarm }
          : await assertChannelInSwarm(deps, from, mirror.where)
        if (!source.ok) { reply(false, source.error); return }
        if (deps.humanInPlaceSwarms.has(source.swarm)) {
          inboxes!.commit([], { ...retry, mirror: undefined })
          reply(true, JSON.stringify(retry.result))
          return
        }
      }
      const attemptKey = JSON.stringify([key, copyOnly ? 'uncommitted' : retry.at])
      const rememberHome = () => inboxes!.markHomeMirrorStarted(key, retry.at)
      const { messageId, copyId, homeChannel } = await tryPublishMirror(deps, mirror, text, files, attemptKey, rememberHome)
      const delivered = copyOnly ? copyId : messageId
      if (delivered) inboxes!.publishMirrored(key, retry.at, delivered, homeChannel)
      const result: PublishResult = delivered ? retry.result : copyOnly
        ? { ...retry.result, copy: 'failed' }
        : { ...retry.result, mirror: 'failed' }
      reply(true, JSON.stringify(result))
    }
    void retryMirror().catch(err => reply(false, inboxError(err)))
    return
  }

  // Loop guard: cap posts per session per minute.
  const limit = deps.busMaxPerMinute ?? 12
  const times = (busPostTimes.get(from) ?? []).filter(t => now - t < 60_000)
  if (times.length >= limit) {
    reply(false, `Agent bus rate limit: max ${limit} posts/minute. Wait before posting again.`)
    return
  }
  times.push(now)
  busPostTimes.set(from, times)

  const configured = Boolean(deps.swarmConfig?.isConfigured())
  const explicitSwarm = Boolean(publish?.swarm)
  const sameSwarmNames = (configured ? swarmMembers(deps, channelSwarm) : allNames(deps)).filter(n => n !== from)
  const crossNames = configured
    ? allNames(deps).filter(n => n !== from && ((!explicitSwarm && canCrossAddress(deps, from)) || canCrossAddress(deps, n)))
    : []
  const addressable = configured ? [...new Set([...sameSwarmNames, ...crossNames])] : sameSwarmNames
  const heard = audience(channelId, deps).filter(n => n !== from)
  const chGeneralId = swarmGeneralId(deps, channelSwarm)
  const chHumanId = swarmHumanId(deps, channelSwarm)
  const defaultLabel = channelId === chGeneralId || channelId === chHumanId ? 'all' : 'subscribers'
  const routed = routeAgentTarget(to, sameSwarmNames, addressable, heard, defaultLabel, channelSwarm, configured, deps)
  if (!routed.ok) {
    if (configured && to) {
      reportSeedFault(deps, 'undeliverable', channelSwarm, `${from} -> ${to}: ${routed.error}`, now)
    }
    reply(false, routed.error)
    return
  }
  const targets = routed.targets
  const toLabel = routed.label
  const allMode = routed.allMode
  if (routed.passive) deps.unread?.bump(heard)
  deps.activity?.markPost(from)

  const humanInPlace = toLabel === 'human' && deps.humanInPlaceSwarms?.has(channelSwarm)
  const humanChannel = toLabel === 'human' && chHumanId && chHumanId !== channelId &&
    !directChannelOwner(deps, channelId) && !humanInPlace ? chHumanId : undefined
  const redirect = humanChannel && (!channelName || channelId === chGeneralId)
  const source = channelName ? `#${channelName}` : '#general'
  const where = redirect ? humanChannel : channelId
  const origin = redirect ? ` (from ${source})` : ''
  const copy = humanChannel && !redirect ? { where: humanChannel, origin: ` (from ${source})` } : undefined
  const meta: ChannelMeta = {
    ...(files?.length && { attachments: files.map(f => f.name).join('; '), attachment_count: String(files.length) }),
    chat_id: channelId,
    ...(channelName && { channel: channelName }),
    user: from,
    source: 'agent-bus',
    from,
    to: toLabel,
    ...(allMode && { all_mode: allMode }),
    ts: new Date(now).toISOString(),
  }

  const body = allMode === 'synthesis' ? `${text}\n\n(synthesis: read this channel for earlier replies before adding anything)` : text
  const result: PublishResult = { publish_id: id, committed: targets }
  const mirror: PublishMirror = {
    where, label: toLabel, origin, copy, from, fingerprint: mirrorFingerprint(text, files), sender,
    // Human-directed posts keep the existing human destination and reply binding.
    ...(home && toLabel !== 'human' && { home: { channel: home, swarm: channelSwarm } }),
  }
  const messages = targets.map(name => {
    const stamped = admission(deps, name, meta)
    if (!stamped) throw new Error('unknown_target')
    const entrySwarm = inboxSwarmFor(deps, name)
    return { name, content: body, meta: stamped, ...(entrySwarm && { swarm: entrySwarm }) }
  })
  const record = publish && targets.length ? { key, result, at: now, mirror } : undefined
  const entries = inboxes?.commit(messages, record) ?? []
  entries.forEach((entry, index) => logCommit(deps, targets[index]!, entry))
  // Prefer a Discord message reference when available, with bounded waiting
  // before delivery to agents. A mirror retry never replays agent transport.
  const seedMirror = humanInPlace ? null : resolveCrossSwarmMirror(deps, from, channelId, channelSwarm, toLabel, targets)
  if (seedMirror) void mirrorToSeedBridge(deps, seedMirror, text).catch(() => {})
  const activityTerm = coordinatorTerm(deps, ws)
  const attemptKey = JSON.stringify([key, record ? now : 'uncommitted'])
  const rememberHome = record && inboxes ? () => inboxes.markHomeMirrorStarted(key, now) : undefined
  void tryPublishMirror(deps, mirror, text, files, attemptKey, rememberHome).then(({ messageId, copyId, homeChannel }) => {
    const copyFailed = !!copy && !copyId
    if (copyId) inboxes?.setMirror([], copyId, sender)
    if (messageId) {
      if (record) inboxes?.publishMirrored(key, now, messageId, homeChannel)
      else {
        inboxes?.setMirror(entries.map(entry => entry.id), messageId, sender, homeChannel)
        if (publish && (publish.publish_id !== undefined || requestId) && !inboxes?.publish(key)) {
          const pendingCopy = copyFailed ? { ...mirror, copyOnly: true as const } : undefined
          inboxes?.commit([], { key, result, at: now, mirror: pendingCopy })
        }
      }
    }
    if (!inboxes) {
      deliverNamed(targets, body, { ...meta, ...(messageId && { message_id: messageId }), ...(homeChannel && { chat_id: homeChannel }) }, deps)
    } else {
      entries.forEach((entry, index) => {
        const pending = inboxes.get(entry.id)
        if (pending) scheduleTransport(deps, targets[index]!, pending)
      })
    }
    if (!messageId && (toLabel === 'human' || (requestId && !targets.length))) { reply(false, 'discord_unavailable'); return }
    if ((messageId || targets.length) && activityTerm !== undefined) coordinatorActivity(deps, ws, activityTerm)
    if (!messageId && targets.length) reply(true, JSON.stringify({ ...result, mirror: 'failed' }))
    else reply(true, JSON.stringify(copyFailed ? { ...result, copy: 'failed' } : result))
  }).catch(err => reply(false, inboxError(err)))

}

type AgentRoute = { ok: true; targets: string[]; label: string; passive: boolean; allMode?: 'independent' | 'synthesis' } | { ok: false; error: string }

/** `to` omitted or `subscribers` = mirror only. `all` = explicit fan-out. Anything else must be exact. */
function routeAgentTarget(
  to: string | undefined,
  sameSwarmNames: readonly string[],
  addressableNames: readonly string[],
  heard: readonly string[],
  defaultLabel: string,
  swarm: string,
  configured: boolean,
  deps: Readonly<WsDeps>,
): AgentRoute {
  if (!to) return { ok: true, targets: [], label: defaultLabel, passive: true }
  const low = to.toLowerCase()
  if (HUMAN_TARGETS.has(low)) return { ok: true, targets: [], label: 'human', passive: false }
  if (low === 'subscribers') return { ok: true, targets: [], label: 'subscribers', passive: true }
  const all = /^(?:@)?all(?::(synthesis|independent))?$/.exec(low)
  if (all) {
    const mode = all[1] === 'synthesis' ? 'synthesis' : 'independent'
    return { ok: true, targets: orderByCost(heard, n => deps.costs?.get(n) ?? 'standard'), label: 'all', passive: false, allMode: mode }
  }
  const resolved = resolveExactInSwarm(to, sameSwarmNames, addressableNames, swarm, configured)
  if (!resolved.ok) return { ok: false, error: resolved.error }
  return { ok: true, targets: [resolved.name], label: resolved.name, passive: false }
}

function deliverNamed(names: readonly string[], text: string, meta: ChannelMeta, deps: Readonly<WsDeps>): void {
  const inboxes = deps.inboxes
  if (!inboxes) {
    for (const name of names) {
      const delay = transportDelay(deps, name, meta)
      if (delay) setTimeout(() => deliver(deps, name, text, meta), delay)
      else deliver(deps, name, text, meta)
    }
    return
  }
  const messages = names.flatMap(name => {
    const stamped = admission(deps, name, meta.routed === 'dispatch' ? { ...meta, to: name } : meta)
    if (!stamped) return []
    const entrySwarm = inboxSwarmFor(deps, name)
    return [{ name, content: text, meta: stamped, ...(entrySwarm && { swarm: entrySwarm }) }]
  })
  const entries = inboxes.commit(messages)
  entries.forEach((entry, index) => {
    const name = messages[index]!.name
    logCommit(deps, name, entry)
    scheduleTransport(deps, name, entry)
  })
}

function transportDelay(deps: Readonly<WsDeps>, name: string, meta: ChannelMeta): number {
  return meta.all_mode && deps.costs?.get(name) !== 'cheap' ? deps.staggerMs ?? 0 : 0
}

function scheduleTransport(deps: Readonly<WsDeps>, name: string, entry: InboxEntry): void {
  const delay = transportDelay(deps, name, entry.meta)
  if (!delay) { transport(deps, name, entry); return }
  setTimeout(() => {
    const current = deps.inboxes?.get(entry.id)
    if (!current) return
    try { transport(deps, name, current) } catch { /* Mail remains committed. */ }
  }, delay)
}

function oneHumanTarget(deps: Readonly<WsDeps> | undefined, meta: ChannelMeta, names: readonly string[], swarm = DEFAULT_SWARM): string | undefined {
  // PR1 has no interim coordinator in non-default swarms; default keeps dispatcher + channelOwners
  // only when no default master candidates are configured (impl-plan-v2 #31-3).
  if (swarm !== DEFAULT_SWARM) return undefined
  if (deps?.swarmConfig?.isConfigured() && deps.swarmConfig.candidatesFor(DEFAULT_SWARM).length > 0) {
    return undefined
  }
  const owner = meta.chat_id ? deps?.channelOwners?.get(meta.chat_id) : undefined
  // An excluded seat may still be explicitly assigned to this channel.
  if (owner && deps?.dispatchExclude?.has(owner) && names.includes(owner)) return owner
  const dispatcher = deps?.dispatcher
  if (dispatcher && !deps?.dispatchExclude?.has(dispatcher) && names.includes(dispatcher)) return dispatcher
  if (owner && names.includes(owner)) return owner
  return undefined
}

/**
 * Short seat names are the dash-suffixes of the project part of a session name:
 * "agy@nas642:catalyst-neon" answers to "catalyst-neon" and "neon". A short name
 * shared by two seats in the pool names neither. Longest names are tried first,
 * so "astra-nick -" beats "astra". A bare name needs a separator (-, –, —, comma,
 * colon) after it; "to <name>" and "@<name>" need only a word boundary.
 */
export function seatByLeadingName(content: string, pool: readonly string[]): string | undefined {
  const owners = new Map<string, Set<string>>()
  for (const name of pool) {
    const colon = name.indexOf(':')
    if (colon < 0) continue
    const parts = name.slice(colon + 1).toLowerCase().split('-')
    for (let i = 0; i < parts.length; i++) {
      const alias = parts.slice(i).join('-')
      if (alias.length < 3 || !/[a-z]/.test(alias)) continue
      if (!owners.has(alias)) owners.set(alias, new Set())
      owners.get(alias)!.add(name)
    }
  }
  const text = content.trimStart().toLowerCase()
  const aliases = [...owners.keys()].filter(a => owners.get(a)!.size === 1).sort((a, b) => b.length - a.length)
  for (const alias of aliases) {
    const esc = alias.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
    const named = new RegExp(`^(?:to\\s+|@)${esc}(?![\\w-])`).test(text) ||
      new RegExp(`^${esc}\\s*[-\u2013\u2014,:](?:\\s|$)`).test(text)
    if (named) return [...owners.get(alias)!][0]
  }
  return undefined
}

/** How long a human post waits for an offline named seat or channel dispatcher. */
export const HOLD_MS = 120_000
const heldPosts = new Map<string, Map<string, { retry: () => void; timer: ReturnType<typeof setTimeout> }>>()
const heldExpired = new Set<string>()

function holdHumanPost(name: string, messageId: string, retry: () => void): void {
  const forName = heldPosts.get(name) ?? new Map()
  heldPosts.set(name, forName)
  if (forName.has(messageId)) return
  const timer = setTimeout(() => {
    forName.delete(messageId)
    heldExpired.add(messageId)
    try { retry() } finally { heldExpired.delete(messageId) }
  }, HOLD_MS)
  timer.unref?.()
  forName.set(messageId, { retry, timer })
}

/** Route posts that were waiting for `name`, now that it is registered. */
export function releaseHeldPosts(name: string): void {
  const forName = heldPosts.get(name)
  if (!forName) return
  heldPosts.delete(name)
  for (const { retry, timer } of forName.values()) {
    clearTimeout(timer)
    retry()
  }
}

/** Live push sessions. Pull-mode and node-only headless agents are not interactive. */
function interactiveNames(deps: Readonly<WsDeps> | undefined, sessions: SessionManager, pool: readonly string[]): string[] {
  const live = new Set((deps ? deps.sessions : sessions).getSessions().map(s => s.name))
  return pool.filter(n => live.has(n) && !pullSessions.has(n) && !deps?.dispatchExclude?.has(n))
}

function dispatchHolder(deps: Readonly<WsDeps>, name: string): string | undefined {
  const target = deps.inboxes?.target(name)
  if (target) return identityKey(target)
  const identity = deps.sessions.registeredIdentity(name)
  return identity?.instanceId ? JSON.stringify([identity.host, identity.instanceId, identity.conversationId]) : undefined
}

function dispatchFallback(deps: Readonly<WsDeps>, job: DispatchMail): string {
  const names = deps.swarmConfig?.isConfigured() ? swarmMembers(deps, job.swarm) : allNames(deps)
  const owner = deps.cheapDispatch!.model.owner
  const eligible = names.filter(name => !deps.dispatchExclude?.has(name))
  return oneHumanTarget(deps, job.meta, eligible, job.swarm) ?? (deps.dispatchExclude?.has(owner) ? '' : owner)
}

function deliverCheapDispatch(deps: Readonly<WsDeps>, job: DispatchMail, result: DispatchResult, bouncing = false): string {
  const dispatch = deps.cheapDispatch!
  const { decision, usage, latencyMs } = result
  const key = JSON.stringify([bouncing ? 'dispatch-bounce' : 'cheap-dispatch', job.swarm, job.id])
  const settle = (owner: string, holder?: string) => {
    try {
      if (bouncing) dispatch.markBounced(job.id)
      else dispatch.finish(job, owner, holder)
      deps.inboxes?.forgetPublish(key)
    } catch {
      // The inbox already has the mail and its deduplication receipt. Leave it in place for recovery.
      process.stderr.write('cheap dispatch: inbox committed, could not clear dispatch state\n')
    }
  }
  const previous = deps.inboxes?.publish(key)
  if (previous) {
    const owner = previous.result.committed[0]!
    settle(owner, previous.holder)
    return owner
  }

  const elected = deps.coordinator?.election.holder(job.swarm).master
  const channelOwner = job.meta.chat_id ? deps.channelOwners?.get(job.meta.chat_id) : undefined
  const fallback = deps.dispatchExclude?.has(dispatch.model.owner) ? dispatchFallback(deps, job) : undefined
  const candidates = bouncing ? [dispatch.model.owner] : [decision.owner, dispatch.model.owner, fallback, elected, channelOwner]
  const chain = [...new Set(candidates.filter((name): name is string => !!name && !deps.dispatchExclude?.has(name)))]
    .filter(name => !deps.swarmConfig?.isConfigured() || knownSwarm(deps, name) === undefined ||
      knownSwarm(deps, name) === job.swarm || isCrossSwarm(deps, name))
  const live = chain.filter(name => onlineBusAgent(deps, name))
  const ordered = live.length ? [...live, ...chain.filter(name => !live.includes(name))] : chain
  // A known owner might move while the API is running. The escalation mailbox stays scoped to the source swarm.
  if (!ordered.length && !deps.dispatchExclude?.has(dispatch.model.owner)) ordered.push(dispatch.model.owner)
  let failure: unknown
  for (const owner of ordered) {
    const holder = dispatchHolder(deps, owner)
    const escalate = decision.escalate || owner === dispatch.model.owner
    try {
      const delivered = deliver(deps, owner, job.text, {
        ...job.meta, to: owner, routed: bouncing ? 'bounced' : 'cheap-dispatch',
        ...(!bouncing && { dispatch_rule: decision.rule, dispatch_reason: decision.reason, dispatch_escalate: String(escalate) }),
      }, undefined, {
        key, holder, swarm: isCrossSwarm(deps, owner) ? callerSwarm(deps, owner) : job.swarm,
      })
      if (!delivered) continue
    } catch (err) {
      failure = err
      continue
    }
    settle(owner, holder)
    dispatch.model.log({
      event: bouncing ? 'cheap_dispatch_bounce' : 'cheap_dispatch',
      messageId: job.id, channel: redactDispatchText(job.meta.channel ?? job.meta.chat_id ?? ''),
      owner, escalate, rule: decision.rule, latencyMs,
      promptTokens: usage?.prompt_tokens ?? 0, completionTokens: usage?.completion_tokens ?? 0,
      ...((!live.length || result.error) && { error: !live.length ? 'no_live_target' : result.error }),
    })
    return owner
  }
  throw failure ?? new Error('inbox_commit_failed')
}

function routeCheapDispatch(deps: Readonly<WsDeps>, job: DispatchMail, members: readonly string[], pool: readonly string[]): string[] {
  const dispatch = deps.cheapDispatch!
  if (dispatch.has(job.id)) return []
  const finish = (result: DispatchResult) => {
    const owner = deliverCheapDispatch(deps, job, result)
    deps.unread?.bump(pool.filter(name => name !== owner))
    return owner
  }
  try {
    dispatch.begin(job)
  } catch {
    const fallback = dispatch.model.fallback(dispatchFallback(deps, job), 'pending_write_failed')
    const owner = finish(fallback)
    deps.onRouteNote?.(`routed to ${owner} (cheap dispatch)`)
    return [owner]
  }
  const recent = dispatch.context(job.meta.chat_id ?? '')
  const precheck = dispatch.model.precheck(job.text, recent)
  if (precheck) {
    const owner = finish(precheck)
    deps.onRouteNote?.(`routed to ${owner} (cheap dispatch)`)
    return [owner]
  }
  dispatch.inFlight.add(job.id)
  deps.onRouteNote?.('dispatching')
  const decide = async () => {
    let result: DispatchResult
    try {
      result = await dispatch.model.choose({
        text: job.text, channel: job.meta.channel ?? 'bus', recent,
        roles: Object.fromEntries(Object.entries(dispatch.roster()).filter(([name]) => !deps.dispatchExclude?.has(name))),
        known: new Set(members.filter(name => !deps.dispatchExclude?.has(name))),
        excluded: deps.dispatchExclude, fallback: dispatchFallback(deps, job),
      })
    } catch { result = dispatch.model.fallback(dispatchFallback(deps, job), 'dispatch_failed') }
    let owner: string
    try { owner = finish(result) } catch {
      owner = finish(dispatch.model.fallback(dispatchFallback(deps, job), 'delivery_failed'))
    }
    deps.onAsyncRouteNote?.(job.meta, `routed to ${owner} (cheap dispatch)`)
  }
  void decide().catch(() => {
    process.stderr.write('cheap dispatch: committed pending mail will be retried\n')
  }).finally(() => dispatch.inFlight.delete(job.id))
  return []
}

export function recoverCheapDispatch(deps: Readonly<WsDeps>): void {
  const dispatch = deps.cheapDispatch
  if (!dispatch) return
  for (const job of dispatch.unresolved()) {
    if (dispatch.inFlight.has(job.id)) continue
    deps.humanMail?.remember(job.text, job.meta, job.swarm)
    try { deliverCheapDispatch(deps, job, dispatch.model.fallback(dispatchFallback(deps, job), 'recovery')) } catch {
      process.stderr.write('cheap dispatch: pending recovery will retry\n')
    }
  }
}

function handleCheapBounce(ws: WsLike, parsed: { requestId?: string; messageId?: string }, deps: Readonly<WsDeps>, sender?: Target): void {
  const name = ws.data.sessionName
  const dispatch = deps.cheapDispatch
  const mail = typeof parsed.messageId === 'string' ? dispatch?.routed(parsed.messageId) : undefined
  if (!dispatch || !name || !mail || mail.owner !== name ||
      (mail.holder && mail.holder !== dispatchHolder(deps, name)) ||
      (!sender && (!ws.data.sendCallback || !deps.sessions.ownsSender(name, ws.data.sendCallback))) ||
      (sender && (!deps.inboxes || !nativeConnection(deps.inboxes, sender)))) {
    sendOperationError(ws, parsed.requestId, 'bounce_not_owner')
    return
  }
  if (mail.bounced) { sendOperationError(ws, parsed.requestId, 'already_bounced'); return }
  try {
    const owner = deliverCheapDispatch(deps, mail, {
      decision: { owner: dispatch.model.owner, escalate: true, reason: 'Owner bounced the post', rule: 'bounce' }, latencyMs: 0,
    }, true)
    if (parsed.requestId) sendToolResult(ws, parsed.requestId, true, owner)
  } catch (err) {
    sendOperationError(ws, parsed.requestId, inboxError(err))
  }
}

function currentDispatcherCaller(ws: WsLike, deps: Readonly<WsDeps>, sender?: Target): boolean {
  const name = ws.data.sessionName
  return !!name && (sender?.alias === name || (!ws.data.renamed && !!ws.data.sendCallback &&
    deps.sessions.isPrimarySender(name, ws.data.sendCallback)))
}

function handleChannelDispatch(
  ws: WsLike,
  parsed: { requestId?: string; channel?: string; mode?: string },
  deps: Readonly<WsDeps>,
  sender?: Target,
): void {
  const { requestId, channel, mode } = parsed
  if (typeof requestId !== 'string' || !requestId) { sendError(ws, 'channel_dispatch requires requestId'); return }
  if (typeof channel !== 'string' || !channel || (mode !== 'on' && mode !== 'off')) {
    sendToolResult(ws, requestId, false, 'channel_dispatch requires a channel ID and mode on or off')
    return
  }
  const me = ws.data.sessionName
  const config = deps.channelDispatch
  const seat = config?.seat(channel)
  if (!config || !seat || !me || !currentDispatcherCaller(ws, deps, sender) ||
      (me !== seat && !config.admins.has(me))) {
    sendToolResult(ws, requestId, false, 'channel_dispatch_forbidden')
    return
  }
  try {
    config.set(channel, mode)
  } catch {
    sendToolResult(ws, requestId, false, 'channel_dispatch_state_unavailable')
    return
  }
  logLifecycle(deps, ws, 'channel_dispatch', `channel=${channel} mode=${mode}`, { name: me })
  sendToolResult(ws, requestId, true, JSON.stringify({ channel, mode }))
}

/** Dispatcher re-delivers a stored human post. Scoped to the dispatcher's swarm (§4). */
function handleDispatch(ws: WsLike, parsed: { requestId?: string; messageId?: string; to?: readonly unknown[] }, deps: Readonly<WsDeps>, sender?: Target): void {
  const requestId = parsed.requestId
  const messageId = parsed.messageId
  const to = parsed.to
  if (typeof requestId !== 'string' || typeof messageId !== 'string' || !Array.isArray(to)) {
    sendError(ws, 'dispatch requires requestId, messageId, and to')
    return
  }
  const me = ws.data.sessionName
  if (!me) { sendToolResult(ws, requestId, false, 'not registered'); return }
  const global = !sender && me === deps.dispatcher
  const local = Array.from(deps.channelDispatch?.aliases() ?? []).includes(me) && currentDispatcherCaller(ws, deps, sender)
  if (!global && !local) {
    sendToolResult(ws, requestId, false, 'only the dispatcher can re-deliver a human message')
    return
  }
  const mySwarm = callerSwarm(deps, me)
  const configured = Boolean(deps.swarmConfig?.isConfigured())
  if (global && deps.coordinator?.get(mySwarm, messageId)) {
    sendToolResult(ws, requestId, false, 'use assign for a master-routed post')
    return
  }
  const saved = deps.humanMail?.get(messageId, configured ? mySwarm : undefined)
  if (!saved) {
    // Distinguish cross-swarm messageId when configured (§8).
    if (global && configured && deps.humanMail?.get(messageId)) {
      reportSeedFault(deps, 'cross_swarm', mySwarm, `${me} denied cross-swarm dispatch for message ${messageId}`)
      sendToolResult(ws, requestId, false, 'cross_swarm')
      return
    }
    sendToolResult(ws, requestId, false, global ? `no human message ${messageId}` : 'only the dispatcher can re-deliver a human message')
    return
  }
  const seat = saved.meta.chat_id && deps.channelDispatch?.seat(saved.meta.chat_id)
  // The current assignment owns pending channel-routed posts after a seat handoff.
  const allowed = saved.channelDispatched ? local && seat === me : !seat && global
  if (!allowed) {
    sendToolResult(ws, requestId, false, 'only the dispatcher can re-deliver a human message')
    return
  }
  const names = configured ? swarmMembers(deps, mySwarm) : allNames(deps)
  const targets: string[] = []
  for (const raw of to) {
    if (typeof raw !== 'string' || !raw) { sendToolResult(ws, requestId, false, 'to must be exact session names'); return }
    if (deps.dispatchExclude?.has(raw)) {
      sendToolResult(ws, requestId, false, `dispatch_excluded: ${raw} is reachable by name only`)
      return
    }
    const resolved = resolveExactInSwarm(raw, names, names, mySwarm, configured)
    if (!resolved.ok) { sendToolResult(ws, requestId, false, resolved.error); return }
    if (!targets.includes(resolved.name)) targets.push(resolved.name)
  }
  if (targets.length === 0) { sendToolResult(ws, requestId, false, 'to must name at least one session'); return }
  deliverNamed(targets, saved.content, {
    ...saved.meta,
    from_human: 'true',
    question_id: messageId,
    message_id: messageId,
    routed: 'dispatch',
  }, deps)
  coordinatorActivity(deps, ws)
  const note = `routed to ${targets.join(', ')}`
  if (saved.meta.chat_id) sendToDiscord(deps.client, saved.meta.chat_id, note)
  sendToolResult(ws, requestId, true, JSON.stringify({ delivered: targets, question_id: messageId }))
}

export function demoteSwarmMaster(deps: Readonly<WsDeps>, swarm: string, alias?: string): string {
  const coordinator = deps.coordinator
  const config = deps.swarmConfig
  if (!coordinator || !config?.isConfigured() || (swarm !== DEFAULT_SWARM && !config.hasSwarm(swarm))) {
    throw new Error('unknown_swarm')
  }
  const current = coordinator.election.holder(swarm)
  const target = alias ? config.canonicalProtectedAlias(alias) ?? alias : current.master
  if (!target || current.master !== target) return 'No matching incumbent.'
  coordinator.election.demote(swarm, target, (deps.now ?? Date.now)())
  coordinator.sweep()
  const next = coordinator.election.holder(swarm)
  return `Master for ${swarm}: ${next.master ?? 'vacant'} (term ${next.term}).`
}

function handleMasterAnswer(ws: WsLike, msg: { answers?: string; to?: string; swarm?: string; term?: number;
  requestId?: string; text: string; files?: unknown }, deps: Readonly<WsDeps>, sender?: Target): boolean {
  if (msg.answers === undefined) return false
  const author = ws.data.sessionName
  if (!deps.coordinator || sender || !author || !ws.data.sendCallback || !deps.sessions.isPrimarySender(author, ws.data.sendCallback)) {
    sendOperationError(ws, msg.requestId, 'stale_term')
    return true
  }
  const swarm = callerSwarm(deps, author)
  if (msg.to !== 'human' || typeof msg.answers !== 'string' || typeof msg.term !== 'number' ||
      (msg.swarm !== undefined && msg.swarm !== swarm)) {
    sendOperationError(ws, msg.requestId, 'answer requires to=human, a message ID and the current term in this swarm')
    return true
  }
  const decoded = decodeFiles(msg.files)
  if (decoded.errors.length) { sendOperationError(ws, msg.requestId, decoded.errors.join(', ')); return true }
  deps.coordinator.answer(swarm, msg.answers, author, msg.text, ws.data, msg.term, decoded.files.map(file => ({
    name: file.name, data: file.attachment.toString('base64'),
  })))
  if (msg.requestId) sendToolResult(ws, msg.requestId, true, JSON.stringify({ disposition: 'answered', message_id: msg.answers }))
  return true
}

/** Process operator overrides only as replies in the original post's channel. */
export function releaseQueuedMasterPost(content: string, meta: ChannelMeta, deps: Readonly<WsDeps>, swarm: string,
  audienceNames?: readonly string[]): boolean {
  if (!deps.coordinator || !meta.in_reply_to || !meta.chat_id) return false
  const post = deps.coordinator.get(swarm, meta.in_reply_to)
  if (!post?.held || post.meta.chat_id !== meta.chat_id) return false
  const fallback = /^!fallback\s*$/i.test(content)
  const mention = /^@([\w.@:/-]+)(?:\s|$)/.exec(content)
  if (!fallback && (!mention || /^all(?::(?:synthesis|independent))?$/i.test(mention[1]!))) return false
  if (post.disposition) {
    deps.onRouteNote?.('This post has already been disposed.')
    return true
  }
  const members = swarmMembers(deps, swarm)
  const pool = audienceNames ? members.filter(name => audienceNames.includes(name)) : members
  let recipients: string[]
  if (fallback) {
    recipients = interactiveNames(deps, deps.sessions, pool)
  } else if (mention && members.includes(mention[1]!)) {
    recipients = [mention[1]!]
  } else {
    deps.onRoutingError?.('unknown_target')
    return true
  }
  if (!recipients.length || recipients.some(name => !admission(deps, name, post.meta))) {
    deps.onRoutingError?.('No addressable recipient is available.')
    return true
  }
  if (deps.swarmConfig?.isPaused(swarm)) throw new Error('swarm_paused')
  deps.coordinator.release(post, recipients)
  deps.onRouteNote?.(`Released original post to ${recipients.join(', ')}.`)
  return true
}

/**
 * Deliver a human-authored message. An exact `@name` wakes that session.
 * A prefix or a typo wakes nobody and asks the sender. Untargeted text wakes
 * the dispatcher, or the channel owner if the dispatcher is offline.
 * With neither, it wakes live interactive sessions and skips headless agents.
 * `@all` is the explicit fan-out and must be the whole token. `@all:synthesis`
 * tells later sessions to read earlier replies; it does not attach them.
 * A Discord reply that also names a session follows the name, not the dispatcher.
 */
export function routeHumanBusMessage(content: string, meta: ChannelMeta, sessions: SessionManager, audienceNames?: readonly string[], deps?: Readonly<WsDeps>, swarm?: string): string[] {
  const configured = Boolean(deps?.swarmConfig?.isConfigured())
  const direct = deps && meta.chat_id ? directChannelOwner(deps, meta.chat_id) : undefined
  if (direct && deps) {
    return deliver(deps, direct, content, { ...meta, to: direct, routed: 'direct-channel' }) ? [direct] : []
  }
  if (configured && deps?.swarmChannels && !deps.swarmChannels.isInitialFetchDone() &&
      meta.chat_id && meta.chat_id !== deps.busChannelId && meta.chat_id !== deps.humanChannelId) {
    // Topic channel before initial fetch: reply swarm_not_ready instead of silent empty fan-out (m4).
    deps.onRoutingError?.('swarm_not_ready')
    return []
  }
  let effectiveSwarm = swarm ?? DEFAULT_SWARM
  if (configured && swarm === undefined && meta.chat_id && deps?.swarmChannels) {
    const cls = deps.swarmChannels.classifyChannel(meta.chat_id)
    if (cls.kind === 'swarm') effectiveSwarm = cls.swarm
  }
  const members = configured && deps
    ? swarmMembers(deps, effectiveSwarm)
    : (deps ? allNames(deps) : sessions.getSessions().map(s => s.name))
  const addressable = configured && deps
    ? [...new Set([...members, ...allNames(deps).filter(n => isCrossSwarm(deps, n))])]
    : members
  const send = (n: string, t: string, m: ChannelMeta) => {
    if (deps) deliver(deps, n, t, m)
    else sessions.routeToSession(n, t, m)
  }
  // For general/human (audienceNames omitted), pool = swarmMembers(effectiveSwarm) (no crossSwarm).
  // For topic channels (audienceNames provided from channelSubscribers), pool includes subscribed crossSwarm.
  const pool = audienceNames ? addressable.filter(n => audienceNames.includes(n)) : members
  deps?.humanMail?.remember(content, meta, effectiveSwarm)
  const replyMeta: ChannelMeta = meta.unbound_reply
    ? { in_reply_to: meta.unbound_reply, question_id: meta.question_id ?? meta.unbound_reply }
    : {}
  // The mode, when present, must be the whole word. `@all-team` and `@all:synthesiz` are not broadcasts.
  const all = content.match(/^\s*@all(?::(synthesis|independent))?(?:\s+|$)([\s\S]*)$/i)
  if (all) {
    const mode = all[1]?.toLowerCase() === 'synthesis' ? 'synthesis' : 'independent'
    const body = all[2]?.trim() ? all[2] : content
    const ordered = orderByCost(pool, n => deps?.costs?.get(n) ?? 'standard')
    const text = mode === 'synthesis' ? `${body}\n\n(synthesis: read this channel for earlier replies before adding anything)` : body
    if (deps) deliverNamed(ordered, text, { ...meta, ...replyMeta, to: 'all', all_mode: mode }, deps)
    else for (const n of ordered) send(n, text, { ...meta, ...replyMeta, to: 'all', all_mode: mode })
    return ordered
  }
  // In a topic channel, a post that opens with a subscriber's short seat name
  // ("Neon - ...", "Astra, ...", "To neon ...", "@neon ...") goes to that seat
  // before any dispatcher or model sees it.
  const seat = audienceNames ? seatByLeadingName(content, pool) : undefined
  // A named subscriber or the channel dispatcher that is reconnecting (a network
  // flap drops every seat on a host for a few seconds) gets the post when it
  // re-registers, instead of the post fanning out to whoever is still live.
  const hold = (name: string): string[] | undefined => {
    if (!deps || !meta.message_id || heldExpired.has(meta.message_id)) return undefined
    holdHumanPost(name, meta.message_id, () => routeHumanBusMessage(content, meta, sessions, audienceNames, deps, swarm))
    deps.onRouteNote?.(`held for ${name} (offline; delivered when it reconnects, or routed normally in ${HOLD_MS / 1000}s)`)
    return []
  }
  if (!seat && audienceNames && deps) {
    const offline = seatByLeadingName(content, audienceNames.filter(n => !liveSession(deps, n) && !deps.inboxes?.target(n)))
    if (offline && seatByLeadingName(content, audienceNames) === offline) {
      const held = hold(offline)
      if (held) return held
    }
  }
  if (seat) {
    send(seat, content, { ...meta, ...replyMeta, to: seat, routed: 'seat-name' })
    deps?.unread?.bump(pool.filter(n => n !== seat))
    deps?.onRouteNote?.(`routed to ${seat} (named at start)`)
    return [seat]
  }
  // A bare first word is not an address. `@name` or `name:` is. "11: no" has a colon
  // but matches nobody, so it falls through instead of becoming an error.
  const m = content.match(/^\s*(@)?([\w.@:/-]+?)(:)?\s+([\s\S]*)$/)
  if (m && (m[1] || m[3])) {
    const token = m[2]
    const resolved = resolveExactInSwarm(token, members, addressable, effectiveSwarm, configured)
    if (resolved.ok) {
      send(resolved.name, m[4], { ...meta, ...replyMeta, to: resolved.name })
      return [resolved.name]
    }
    const prefix = members.some(n => n.startsWith(token))
    if (m[1] || prefix) {
      deps?.onRoutingError?.(resolved.error)
      return []
    }
  }
  const channel = meta.chat_id
  const channelSeat = channel && deps?.channelDispatch?.seat(channel)
  if (channel && channelSeat && deps && deps.channelDispatch?.mode(channel) === 'on' && meta.message_id &&
      members.includes(channelSeat) && !pullSessions.has(channelSeat) && !deps.dispatchExclude?.has(channelSeat)) {
    const native = deps.inboxes?.target(channelSeat)
    const live = native ? !!nativeConnection(deps.inboxes!, native) : liveSession(deps, channelSeat)
    const saved = deps.humanMail?.get(meta.message_id, effectiveSwarm)
    if (live && saved && deliver(deps, channelSeat, content, { ...meta, ...replyMeta, to: channelSeat, routed: 'dispatcher' })) {
      deps.humanMail?.markChannelDispatched(meta.message_id, effectiveSwarm, replyMeta)
      deps.unread?.bump(pool.filter(name => name !== channelSeat))
      deps.onRouteNote?.(`routed to ${channelSeat}`)
      return [channelSeat]
    }
  }
  // No live dispatcher: the channel's default seat gets the post with no model involved.
  const fallbackSeat = channel ? deps?.channelDefaults?.get(channel) : undefined
  if (fallbackSeat && deps && members.includes(fallbackSeat)) {
    if (!liveSession(deps, fallbackSeat) && !deps.inboxes?.target(fallbackSeat)) {
      const held = hold(fallbackSeat)
      if (held) return held
    }
    if (deliver(deps, fallbackSeat, content, { ...meta, ...replyMeta, to: fallbackSeat, routed: 'channel-default' })) {
      deps.unread?.bump(pool.filter(n => n !== fallbackSeat))
      deps.onRouteNote?.(`routed to ${fallbackSeat} (channel default)`)
      return [fallbackSeat]
    }
  }
  if (channel && channelSeat && deps && deps.channelDispatch?.mode(channel) === 'on' && meta.message_id &&
      !deps.inboxes?.target(channelSeat) && !liveSession(deps, channelSeat) && !pullSessions.has(channelSeat) &&
      !deps.dispatchExclude?.has(channelSeat)) {
    const held = hold(channelSeat)
    if (held) return held
  }
  if (!channelSeat && configured && deps?.coordinator?.enabled(effectiveSwarm) && meta.message_id && meta.chat_id) {
    const master = deps.coordinator.accept(effectiveSwarm, meta.message_id, content, { ...meta, ...replyMeta }, audienceNames !== undefined)
    if (master) {
      deps.unread?.bump(pool.filter(name => name !== master))
      deps.onRouteNote?.(`routed to ${master}`)
      return [master]
    }
    deps.onRouteNote?.('queued_for_master')
    return []
  }
  if (!channelSeat && deps?.cheapDispatch?.enabled && deps.inboxes && meta.from_human === 'true' && meta.message_id && meta.chat_id) {
    const owner = deps.channelOwners?.get(meta.chat_id)
    if (!owner || (owner === deps.cheapDispatch.model.owner && !deps.dispatchExclude?.has(owner))) {
      return routeCheapDispatch(deps, {
        id: meta.message_id, swarm: effectiveSwarm, text: content, meta: { ...meta, ...replyMeta },
      }, members, pool)
    }
  }
  const one = channelSeat ? undefined : oneHumanTarget(deps, meta, members, effectiveSwarm)
  if (one) {
    send(one, content, { ...meta, ...replyMeta, to: one, routed: 'dispatcher' })
    deps?.unread?.bump(pool.filter(n => n !== one))
    deps?.onRouteNote?.(`routed to ${one}`)
    return [one]
  }
  const interactive = orderByCost(interactiveNames(deps, sessions, pool), n => deps?.costs?.get(n) ?? 'standard')
  if (interactive.length > 0) {
    for (const n of interactive) send(n, content, { ...meta, ...replyMeta, to: n, routed: 'interactive' })
    deps?.onRouteNote?.(`routed to ${interactive.join(', ')} (no dispatcher; live interactive only)`)
    return interactive
  }
  deps?.onRouteNote?.(members.length
    ? 'not routed: no live interactive session is connected. Headless agents were not woken.'
    : 'not routed: no agent sessions are connected.')
  return []
}

function channelActor(ws: WsLike, sender?: Target): ChannelOwner | undefined {
  if (sender) return { identity: identityKey(sender) }
  const { sessionName, instanceId, legacyHost } = ws.data
  if (!sessionName || !instanceId || !legacyHost) return undefined
  return { name: sessionName, instanceId, host: legacyHost }
}

function channelActorKey(actor: ChannelOwner): string {
  return 'identity' in actor ? 'native:' + actor.identity : 'legacy:' + JSON.stringify([actor.host, actor.instanceId])
}

async function handleChannelOp(ws: WsLike, msg: { type: string; requestId: string; channel?: string; name?: string; topic?: string; replacement?: string; session?: string; swarm?: string }, deps: Readonly<WsDeps>, sender?: Target): Promise<void> {
  // A legacy alias change cannot confer or carry administrative privileges.
  const caller = ws.data.sessionName
  const admin = caller && !ws.data.renamed && deps.admins?.has(caller)
  if (msg.session && caller && msg.session !== caller && !admin) {
    sendToolResult(ws, msg.requestId, false, 'only admin sessions may act for another session')
    return
  }
  if (admin && msg.session && caller && msg.session !== caller && deps.swarmConfig?.isConfigured()) {
    // Acting across swarms needs a cross-swarm admin (§4).
    const actorSwarm = knownSwarm(deps, msg.session) ?? DEFAULT_SWARM
    if (actorSwarm !== callerSwarm(deps, caller) && !isCrossSwarm(deps, caller)) {
      reportSeedFault(deps, 'cross_swarm', callerSwarm(deps, caller), `${caller} denied admin op for ${msg.session} (swarm=${actorSwarm})`)
      sendToolResult(ws, msg.requestId, false, 'cross_swarm')
      return
    }
  }
  const me = (admin && msg.session) || caller
  const ops = deps.channelOps
  const subs = deps.subs
  if (!me || !caller) { sendToolResult(ws, msg.requestId, false, 'not registered'); return }
  if (!ops || !subs) { sendToolResult(ws, msg.requestId, false, 'channels disabled: router has no DISCORD_BUS_CHANNEL'); return }
  const target = sender?.alias === me ? sender : deps.inboxes?.target(me)
  const identity = target && identityKey(target)
  const configured = Boolean(deps.swarmConfig?.isConfigured())
  const reqSwarm = configured
    ? resolveRequestedSwarm(deps, me, msg.swarm)
    : { ok: true as const, swarm: DEFAULT_SWARM }
  if (!reqSwarm.ok) { sendToolResult(ws, msg.requestId, false, reqSwarm.error); return }
  const targetSwarm = reqSwarm.swarm

  try {
    if (msg.type === 'channelList') {
      if (configured && targetSwarm !== DEFAULT_SWARM && deps.swarmChannels && !deps.swarmChannels.isSwarmReady(targetSwarm)) {
        sendToolResult(ws, msg.requestId, false, 'swarm_not_ready')
        return
      }
      const list = await ops.list(targetSwarm)
      const genId = swarmGeneralId(deps, targetSwarm)
      const humId = swarmHumanId(deps, targetSwarm)
      const out = list.map(c => ({
        id: c.id, name: c.name, topic: c.topic ?? undefined,
        default: c.id === genId,
        human: c.id === humId,
        subscribed: c.id === genId || c.id === humId ||
          (directChannelOwner(deps, c.id) ? directChannelOwner(deps, c.id) === me : subs.has(me, c.id, identity)),
        subscribers: c.id === genId || c.id === humId ? ['(everyone)'] : channelSubscribers(deps, c.id),
      }))
      sendToolResult(ws, msg.requestId, true, JSON.stringify(out))
      return
    }
    if (msg.type === 'channelCreate') {
      const creator = channelActor(ws, sender)
      if (!msg.name) { sendToolResult(ws, msg.requestId, false, 'channel_create requires name'); return }
      const cleanName = msg.name.replace(/^#/, '').trim().toLowerCase()
      if (configured && targetSwarm !== DEFAULT_SWARM && (cleanName === 'general' || cleanName === 'human')) {
        sendToolResult(ws, msg.requestId, false, 'reserved_swarm_channel')
        return
      }
      if (configured && targetSwarm !== DEFAULT_SWARM && deps.swarmChannels && !deps.swarmChannels.isSwarmReady(targetSwarm)) {
        sendToolResult(ws, msg.requestId, false, 'swarm_not_ready')
        return
      }
      const existing = await ops.resolve(msg.name, targetSwarm)
      if (existing) {
        const check = await assertChannelInSwarm(deps, me, existing.id)
        if (!check.ok) { sendToolResult(ws, msg.requestId, false, check.error); return }
      }
      const ch = existing ?? await ops.create(msg.name, msg.topic, targetSwarm)
      if (directChannelOwner(deps, ch.id)) {
        sendToolResult(ws, msg.requestId, false, 'direct_channel_managed')
        return
      }
      if (!existing && creator) subs.recordChannelOwner(ch.id, creator)
      subs.add(me, ch.id, identity)
      sendToolResult(ws, msg.requestId, true, JSON.stringify({ ...ch, created: !existing, subscribed: true }))
      return
    }
    if (msg.type === 'channelSetTopic') {
      if (typeof msg.channel !== 'string' || !msg.channel.trim()) {
        sendToolResult(ws, msg.requestId, false, 'channel_set_topic requires channel')
        return
      }
      if (typeof msg.topic !== 'string' || msg.topic.length > CHANNEL_TOPIC_MAX) {
        sendToolResult(ws, msg.requestId, false, 'invalid_channel_topic')
        return
      }
      const channel = await ops.resolve(msg.channel, targetSwarm)
      if (!channel) { sendToolResult(ws, msg.requestId, false, 'unknown_channel'); return }
      const check = await assertChannelInSwarm(deps, ws.data.sessionName!, channel.id)
      if (!check.ok) { sendToolResult(ws, msg.requestId, false, check.error); return }
      if (msg.swarm && check.swarm !== targetSwarm) { sendToolResult(ws, msg.requestId, false, 'cross_swarm'); return }
      if (configured && directChannelOwner(deps, channel.id)) { sendToolResult(ws, msg.requestId, false, 'direct_channel_managed'); return }
      const topicCore = deps.swarmChannels?.isSwarmCoreChannel(channel.id)
      if (check.bridge || topicCore?.role === 'bridge') {
        sendToolResult(ws, msg.requestId, false, SEED_BRIDGE_DISPLAY_ONLY_ERROR)
        return
      }
      const caller = ws.data.sessionName
      const current = caller && (sender
        ? deps.inboxes && nativeConnection(deps.inboxes, sender) && deps.inboxes.key(caller) === identityKey(sender)
        : ws.data.sendCallback && deps.sessions.ownsSender(caller, ws.data.sendCallback))
      if (!caller || !current) {
        sendToolResult(ws, msg.requestId, false, 'not_channel_owner')
        return
      }
      const actor = channelActor(ws, sender)
      const key = actor && channelActorKey(actor)
      const topicAdmin = sender && key && deps.topicAdmins?.has(key)
      const protectedChannel = channel.id === deps.busChannelId || channel.id === deps.humanChannelId || !!topicCore
      const owner = !!actor && !!key && (deps.topicChannelOwners?.get(channel.id) === key || subs.isChannelOwner(channel.id, actor))
      if (!topicAdmin && (protectedChannel || !owner)) {
        sendToolResult(ws, msg.requestId, false, 'not_channel_owner')
        return
      }
      if (!ops.setTopic) { sendToolResult(ws, msg.requestId, false, 'channel_topic_edit_unavailable'); return }
      const { previousTopic, ...updated } = await ops.setTopic(channel.id, msg.topic, `agent-bus channel_set_topic requested by ${caller}`)
      const audit = `**Topic changed by ${caller}**\n${previousTopic || '(empty)'} → ${updated.topic || '(empty)'}`
      let logged = true
      for (const content of chunk(audit, deps.chunkLimit, deps.chunkMode)) {
        if (!await sendToDiscord(deps.client, channel.id, content, undefined, undefined, true)) logged = false
      }
      sendToolResult(ws, msg.requestId, true, JSON.stringify({ ...updated, ...(!logged && { audit: 'failed' }) }))
      return
    }
    const ch = msg.channel ? await ops.resolve(msg.channel, targetSwarm) : null
    if (!ch) { sendToolResult(ws, msg.requestId, false, `Unknown channel "${msg.channel ?? ''}" (use channel_list)`); return }
    const chCheck = await assertChannelInSwarm(deps, me, ch.id)
    if (!chCheck.ok) { sendToolResult(ws, msg.requestId, false, chCheck.error); return }
    if (caller !== me) {
      const callerCheck = await assertChannelInSwarm(deps, caller, ch.id)
      if (!callerCheck.ok) { sendToolResult(ws, msg.requestId, false, callerCheck.error); return }
    }
    if (msg.swarm && chCheck.swarm !== targetSwarm) {
      sendToolResult(ws, msg.requestId, false, 'cross_swarm')
      return
    }
    const directOwner = directChannelOwner(deps, ch.id)
    if (directOwner) {
      if (msg.type === 'channelArchive' && admin && !deps.channelOwners?.has(ch.id) && deps.agentChannels?.owner(ch.id)) {
        const archiveReason = `archived by ${caller}`
        const directOps: Pick<AgentChannelOps, 'update'> = deps.agentChannelOps ?? {
          async update(id, info, archived, archiveNote) {
            if (archived && ops.archive) await ops.archive(id, agentChannelTopic(info, true, archiveNote), info.swarm)
          },
        }
        const archived = await deps.agentChannels.archiveNow(ch.id, directOps, archiveReason, {
          stayArchivedWhileOnline: onlineBusAgent(deps, directOwner),
        })
        if (!archived) {
          sendToolResult(ws, msg.requestId, false, 'direct_channel_managed')
          return
        }
        const notice = `ARCHIVED by ${caller} — direct channel for ${directOwner} (will unarchive if agent returns)`
        sendToDiscord(deps.client, ch.id, `**${notice}**`)
        sendToolResult(ws, msg.requestId, true, JSON.stringify({ ...ch, archived: true, directOwner }))
        return
      }
      sendToolResult(ws, msg.requestId, false, 'direct_channel_managed')
      return
    }
    const chCore = deps.swarmChannels?.isSwarmCoreChannel(ch.id)
    const isCoreGeneral = ch.id === deps.busChannelId || chCore?.role === 'general'
    const isCoreHuman = ch.id === deps.humanChannelId || chCore?.role === 'human'
    const isCoreBridge = Boolean(chCheck.bridge || chCore?.role === 'bridge')
    // Without config, keep today's BUS_CHANNEL note+success short-circuit before channelArchive (m1).
    if (!configured && ch.id === deps.busChannelId) {
      sendToolResult(ws, msg.requestId, true, JSON.stringify({ ...ch, note: 'default bus channel: every session always receives it' }))
      return
    }
    if (msg.type === 'channelArchive') {
      if (isCoreGeneral) { sendToolResult(ws, msg.requestId, false, 'cannot archive the general bus channel'); return }
      if (isCoreHuman) { sendToolResult(ws, msg.requestId, false, 'cannot archive the human channel'); return }
      if (isCoreBridge) { sendToolResult(ws, msg.requestId, false, 'cannot archive seed:bridge'); return }
      const repl = msg.replacement ? await ops.resolve(msg.replacement, chCheck.swarm) : null
      if (msg.replacement && !repl) { sendToolResult(ws, msg.requestId, false, `Unknown replacement channel "${msg.replacement}"`); return }
      if (repl) {
        const replCheck = await assertChannelInSwarm(deps, me, repl.id)
        if (!replCheck.ok) { sendToolResult(ws, msg.requestId, false, replCheck.error); return }
        if (replCheck.swarm !== chCheck.swarm) { sendToolResult(ws, msg.requestId, false, 'cross_swarm'); return }
        if (replCheck.bridge || deps.swarmChannels?.isSwarmCoreChannel(repl.id)?.role === 'bridge') {
          sendToolResult(ws, msg.requestId, false, SEED_BRIDGE_DISPLAY_ONLY_ERROR)
          return
        }
      }
      if (repl?.id === ch.id) { sendToolResult(ws, msg.requestId, false, 'replacement is the same channel'); return }
      const note = `ARCHIVED by ${me}${repl ? ` — continue in #${repl.name} (${repl.id})` : ''}`
      if (ops.archive) await ops.archive(ch.id, note, chCheck.swarm)
      const moved = channelSubscribers(deps, ch.id)
      subs.moveChannel(ch.id, repl?.id)
      sendToDiscord(deps.client, ch.id, `**${note}**`)
      sendToolResult(ws, msg.requestId, true, JSON.stringify({ ...ch, archived: true, movedSubscribers: moved, ...(repl && { replacement: repl }) }))
      return
    }
    if (isCoreBridge) {
      sendToolResult(ws, msg.requestId, false, SEED_BRIDGE_DISPLAY_ONLY_ERROR)
      return
    }
    if (isCoreGeneral) {
      sendToolResult(ws, msg.requestId, true, JSON.stringify({ ...ch, note: 'default bus channel: every session always receives it' }))
      return
    }
    const changed = msg.type === 'channelSubscribe' ? subs.add(me, ch.id, identity) : subs.remove(me, ch.id, identity)
    sendToolResult(ws, msg.requestId, true, JSON.stringify({ ...ch, subscribed: msg.type === 'channelSubscribe', changed }))
  } catch (err: unknown) {
    sendToolResult(ws, msg.requestId, false, `${msg.type} failed: ${err instanceof Error ? err.message : String(err)}`)
  }
}
