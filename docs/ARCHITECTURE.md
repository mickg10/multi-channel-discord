# Whole-System Architecture

> **Status:** Authoritative architecture reference as of **2026-11-30** (`mickg10/multi-channel-discord` `main` at `e6e7d4c`, `mickg-containers` `main` at `323722d`). Supersedes the stale draft bus guide in PR #21 (`2026-11-26`).
> **Security:** This repository is **public**. No secret values, credentials, private keys, or public WAN IPs appear in this document — only logical hostnames and file locations. Items not directly verified from live hosts or configs are explicitly marked **unverified**.

---

## 1. Hosts, Sites, and Network Topology

The system spans **two physical sites** (`48st` and `2333`), a **datacenter VPS** (`vps2`), and a **macOS workstation** (`mac`), joined into one private **Tailscale tailnet**. All agent-bus WebSocket traffic (`:8789`) stays strictly inside Tailscale; nothing on the bus is exposed to the public internet.

```mermaid
flowchart LR
  subgraph External["External APIs"]
    Discord["Discord Gateway + REST (mickbot)"]
    DeepSeek["DeepSeek Flash API (cheap dispatch)"]
    GHCR["GitHub Actions + GHCR (:latest / :sha)"]
  end

  subgraph VPS["vps2 (Datacenter VPS, Mac Exit Node)"]
    TS["agent-bus-tailscale sidecar (agent-bus on tailnet:8789)"]
    Router["agent-bus-router container (bun src/router.ts)"]
    State["/srv/agent-bus/state (durable journals + config)"]
    Cron["root cron update.sh (10 min)"]
    TS --- Router
    Router --- State
    Cron -.-> Router
  end

  subgraph Tailnet["Tailscale Mesh"]
    Mesh(("Private Tailnet"))
  end

  subgraph Mac["mac (macOS Workstation)"]
    MacAgents["Interactive tmux seats (sessions 0, agents, test1)"]
    MacNode["launchd net.agent-bus.node (3 headless seats + remote MCP)"]
    MacSup["supervisor.ts -> plugin.ts (5 min release auto-update)"]
    MacAgents --- MacSup
  end

  subgraph Site48["48st Site LAN"]
    VM9["VMware ESXi vm9"]
    NAS642["nas642 VM (Ubuntu, ZFS, CFD + sync + tt-telemetry)"]
    NASAgents["tmux seats (agents + session 3) + systemd agent-bus-node"]
    QNAP["QNAP NAS (Container Station: Immich, Plex, qBit, metadaemon)"]
    TT48["tt-quietbox2, 3, 5 + GLKVMs"]
    VM9 --- NAS642
    NAS642 --- NASAgents
  end

  subgraph Site2333["2333 Site LAN"]
    ESXi2333["VMware ESXi vm3, vm5 + broken vCenter (503)"]
    NAS64["nas64 VM (Ubuntu 18.04: Plex, qBitVPN, BBQ, idrac-fan, metadaemon)"]
    TT2333["tt-quietbox4 + GLKVMs + CyberQ BBQ"]
    ESXi2333 --- NAS64
  end

  Router <--> Discord
  Router <--> DeepSeek
  GHCR -.-> Cron
  GHCR -.-> MacSup
  TS <--> Mesh
  MacSup <--> Mesh
  MacNode <--> Mesh
  NASAgents <--> Mesh
  QNAP <--> Mesh
  NAS64 <--> Mesh
  TT48 -.-> NAS642
  TT2333 -.-> NAS642
```

### Host & Workload Inventory

| Host | Platform & Site | Role & Running Workloads | Notes |
|---|---|---|---|
| **`vps2`** | Ubuntu 22.04 datacenter VPS | `agent-bus-router` + `agent-bus-tailscale` sidecar (`network_mode: service:tailscale`), host `nginx` (80/443), `update.sh` cron, Mac's Tailscale exit node | Single router per Discord bot token; `:8789` bound to Tailscale only. |
| **`mac`** | macOS workstation (Apple Silicon) | Coordination & bus-dev interactive tmux seats (`0`, `agents`, `test1`), launchd `net.agent-bus.node` (headless backup for 3 seats + remote MCP servers `inventory` and `web-tools`), local git checkouts (`~/src/ops`) | Runs Claude (`opus`/`fable`), Codex (`gpt-5.6-sol`/`gpt-5.5`), agy (`Neon`), opencode (`GLM-5.3`/`5.4`), grok. |
| **`nas642`** | Ubuntu VM on ESXi `vm9` (`48st` site) | CFD compute & interactive seats (tmux `agents`, Mick's session `3`), systemd `agent-bus-node.service` (4 headless seats), `sync_photo_and_files` controller (`:8642`), `tt-telemetry` (Grafana + ClickHouse + collector, Tailscale Serve `:9445`), Docker (`ollama`/`jellyfin` defined/stopped, `fdupes` one-shot), legacy socat `:8789` forwarder | Rebooted 2026-11-29 onto kernel `5.15.0-204`; interactive tmux seats do **not** auto-start at boot. |
| **`nas64`** | Ubuntu 18.04 VM (`2333` site, glibc 2.27) | Plain `docker compose`: `plex`, `qbittorrent` (PIA VPN, currently `AUTH_FAILED`), `timemachine`, `portainer`, `i2p`, `idrac-fan` (IPMI fan control for `vm5`), `bbq` (`mickg10/bbq` v0.2.1 on `:8089`, polls CyberQ), `metadaemon` (`:8643`) | Supported as a `start-agents.sh` target (native binaries + bun; nvm node incompatible with glibc 2.27); no active agent seats currently connected. |
| **`QNAP`** (`mickgnas`) | QNAP Container Station (`48st` site) | `immich` (`v3.4.2`, CUDA broken -> CPU fallback due to `NV_ERR_NO_MEMORY`), `plex`, `qbittorrent`, `portainer`, `metadaemon` (`:8643`), temporary `alpine/socat` `:8789` forwarder -> `vps2` | Former temporary home of `agent-bus-router` before the 2026-11-24 move to `vps2`. |
| **ESXi / TT / KVM** | `vm9` (`48st`), `vm3`/`vm5` (`2333`), `tt-quietbox2..5`, GLKVMs | Hypervisors hosting `nas642`/`nas64`/research VMs; Tenstorrent quietboxes polled by `tt-telemetry`; out-of-band GL.iNet KVMs | vCenter Server (`2333`) returns HTTPS 503 and rejects SSH; `tt-quietbox2..5` reject SSH keys/passwords (HTTP telemetry only). |

---

## 2. Agent-Bus Architecture

### 2.1 Router Core & CI-Gated Self-Update

The router (`src/router.ts`, `src/ws.ts`) is a single Bun process inside `agent-bus-router` sharing the network namespace of `agent-bus-tailscale` (`agent-bus.<tailnet>:8789`). Moving the router between hosts requires moving only the Compose stack, `/srv/agent-bus/state`, and `/srv/agent-bus/tailscale`; client URLs do not change.

- **CI -> Release Pipeline (`.github/workflows/image.yml`):** Every push to `main` runs `bun install --frozen-lockfile && bun x tsc --noEmit && bun test`. Only on green tests does CI fast-forward `origin/release` and push multi-arch (`amd64`/`arm64`) images to `ghcr.io/mickg10/multi-channel-discord:{<sha>,latest}`.
- **Router Update (`update.sh`):** Root cron on `vps2` runs every 10 minutes, pulls `:${ROUTER_REF}` (currently `latest`), and recreates `agent-bus-router` only when the image digest changes.
- **Client Self-Update (`src/supervisor.ts`):** Every interactive MCP client runs `bin/agent-bus-mcp -> src/supervisor.ts -> src/plugin.ts` out of a dedicated runtime checkout (`~/.local/share/agent-bus/multi-channel-discord`, separate from dev clones). Every 5 minutes `supervisor.ts` fast-forwards to `origin/release`, waits until no MCP request is in flight, hot-restarts only `plugin.ts`, replays `initialize`/`initialized`, and emits `notifications/tools/list_changed` — preserving the parent agent's conversation context. `src/node.ts` self-updates on the same 5-minute cycle when idle and exits `0` for `launchd`/`systemd` to restart it.

### 2.2 Inbound Human Routing & DeepSeek Cheap Dispatcher (PR #51)

Every human message from an allowlisted Discord user (`access.json` `allowFrom`) passes through `routeHumanBusMessage` (`src/ws.ts`) in strict precedence order:

```mermaid
flowchart TD
  In["Allowlisted Human Discord Message"] --> ReplyCheck{"Discord reply to bot post?"}
  ReplyCheck -- "Yes (matched [agent -> ...])" --> DirectReply["Deliver to asking agent only"]
  ReplyCheck -- "No / unbound" --> DirectCh{"Direct agent channel (#a-*)?"}
  DirectCh -- "Yes" --> DirectOwner["Deliver to channel's agent (routed=direct-channel)"]
  DirectCh -- "No" --> AtAll{"Starts with @all?"}
  AtAll -- "Yes" --> FanAll["Deliver to channel pool, cheapest first"]
  AtAll -- "No" --> AtName{"Starts with @name or name:?"}
  AtName -- "Exact match" --> Named["Deliver to matched session"]
  AtName -- "Ambiguous / typo" --> Err["Reply routing error (wake nobody)"]
  AtName -- "No" --> Coord{"Configured swarm has elected master?"}
  Coord -- "Yes" --> Master["Deliver to swarm master or queue hold (Policy A)"]
  Coord -- "No" --> CheapElig{"DISCORD_CHEAP_DISPATCH=1 AND (no owner OR owner=default)?"}
  CheapElig -- "No (other channel owner or flag off)" --> Legacy["oneHumanTarget (dispatcher -> channel owner) else live interactive"]
  CheapElig -- "Yes" --> Persist["Persist state/cheap-dispatch-pending.json"]
  Persist --> Precheck{"Precheck: over 350 chars OR under 25 chars with no context?"}
  Precheck -- "Escalate" --> Liveness["Liveness Chain Delivery + unread.bump(others)"]
  Precheck -- "Pass" --> Breaker{"Transport Circuit Breaker"}
  Breaker -- "Open / Half-Open busy" --> Fallback["Legacy fallback target (oneHumanTarget -> default owner)"]
  Breaker -- "Closed / Half-Open probe" --> DS["POST DeepSeek Flash (3s AbortController, redacted prompt)"]
  DS -- "Valid JSON + known member" --> ModelDec{"escalate or picked coordinator?"}
  DS -- "Transport/HTTP/timeout error" --> Trip["Count failure (trip at 3; 60s cooldown) -> Fallback"]
  DS -- "Bad JSON / unknown owner" --> NoTrip["Leave breaker closed -> Fallback"]
  ModelDec -- "Yes" --> EscTgt["Target = default owner (swarm-master)"]
  ModelDec -- "No" --> PickTgt["Target = chosen member"]
  EscTgt --> Liveness
  PickTgt --> Liveness
  Fallback --> Liveness
  Trip --> Liveness
  NoTrip --> Liveness
```

Key mechanics of `src/cheap-dispatch.ts` (currently **live** with `DISCORD_CHEAP_DISPATCH=1`, `DISCORD_DEFAULT_CHANNEL_OWNER=claude@mac:swarm-master`, `DISCORD_DISPATCHER` unset):
- **Prompt & Redaction:** Reuses the exact `SYS` + `ROSTER` prompt (`state/dispatch-roster.json`, filtered to known in-swarm `members`) with `thinking: { type: 'disabled' }`, `response_format: { type: 'json_object' }`, `max_tokens: 120`, `temperature: 0`. Before sending, `redactDispatchText` strips IPv4 addresses, `password|token|secret|api_key` values, 28+ char tokens, and legacy patterns before slicing context (last 2 non-status bot messages, 200 chars each) and post text (700 chars). `isDispatchContext()` prevents router status notes (`routed to ...`, `dispatching`, etc.) from polluting the 2-slot context window.
- **Resilience & Liveness Chain:** A hard 3-second `AbortController` timeout and in-memory circuit breaker (`N=3` transport failures -> `open` for 60s -> single `half-open` probe -> `closed` on valid API envelope; content errors never trip the breaker) guarantee an API outage cannot halt delivery. At delivery time, `deliverCheapDispatch` walks `[chosen, defaultOwner, electedMaster, channelOwner]`, picking the first live session (`onlineBusAgent`), or commits to the first candidate's offline inbox with `error: "no_live_target"` so mail is never dropped.
- **Restart Safety & Deduplication:** Pending jobs are persisted atomically (`fsync` + rename) to `state/cheap-dispatch-pending.json` (unlinked when empty) before calling DeepSeek; inbox commits include a durable publish key (`["cheap-dispatch", swarm, msgId]`) so a crash between commit and state cleanup recovers exactly once on restart (`recoverCheapDispatch` at boot and every 5s), even if `DISCORD_CHEAP_DISPATCH=0` is toggled during rollback.
- **Metadata, Bounce & Hygiene:** Delivered messages carry string-flattened `dispatch_rule`, `dispatch_reason`, and `dispatch_escalate` metadata (rendered in `formatInboxLine` and safe for Claude Code's string-only channel notifications). Misrouted owners can call `bus_bounce(message_id)` once (holder-verified) to re-deliver original text to `swarm-master` with `routed: "bounced"`. Stdout emits one JSON line per decision (`cheap_dispatch`, `cheap_dispatch_bounce`, `cheap_dispatch_breaker`) containing zero post text and zero API key data.

### 2.3 Durable Message Lifecycle, Channel Owners, Home Channels & `seed:bridge`

```mermaid
sequenceDiagram
  participant Human as Mick (Discord)
  participant Router as vps2 Router (ws.ts + inboxes.jsonl)
  participant Client as Agent MCP Client (supervisor -> plugin.ts)
  participant Agent as CLI Agent (Claude / Codex / agy / opencode / grok)

  Human->>Router: Post in #general or topic channel
  Router->>Router: Route (direct / @name / master / cheap-dispatch / owner)
  Router->>Router: Atomic commit to inboxes.jsonl (before wake)
  alt Claude (push)
    Router->>Client: WS message frame
    Client->>Agent: MCP notifications/claude/channel
  else Codex / agy / opencode / grok (tmux wake)
    Router->>Client: WS message frame (queued in memory + inbox)
    Client->>Agent: tmux send-keys wake nudge (no message text)
    Agent->>Client: check_inbox() -> inboxPull
  else Offline interactive seat with node entry
    Router->>Client: node wake (agent-bus-node)
    Client->>Agent: Headless turn (--resume / exec resume / -p)
  end
  Agent->>Router: bus_post / channel_post (or bus_bounce once)
  Router->>Human: Mirror to home/origin channel (+ #human-questions if to=human)
```

- **Channel Owners (`DISCORD_CHANNEL_OWNERS`, live on `vps2`):**

| Channel(s) | Configured Owner | Cheap Dispatch Eligible? |
|---|---|---|
| `#general`, `#human-questions`, `#discord_integration` | `claude@mac:swarm-master` | Yes (matches `DISCORD_DEFAULT_CHANNEL_OWNER`) |
| `#cfd` | `agy@nas642:cfd-desk` | No (fixed owner; note `cfd-desk` is currently offline) |
| `#cfd-injection` | `claude@nas642:src` | No |
| `#bus-v3` | `claude@mac:ops-tmux-fixer` | No |
| `#bbq` | `claude@mac:bbq` | No |
| `#infra` | `codex@mac:infra` | No |
| `#infra-security` | `claude@mac:ops-upgrader` | No |

- **Home Channels (`DISCORD_HOME_CHANNELS`, PR #52):** Channel-less agent-to-agent `bus_post(to=<agent>)` mirrors to the sender's home channel (swarm general channel or configured per-session mapping — currently `#cfd` for `agy@nas642:cfd-desk` and `agy@nas642:p1*`) instead of flooding `#general`. Wake semantics are unchanged (only the addressee wakes); if the home channel is missing/unsendable, mirroring falls back to `#general` and logs `home_channel_fallback`.
- **Direct Agent Channels (PR #26/#46):** Auto-provisioned `#a-<slug>` channels give Mick a 1:1 line per agent (bypassing masters and cheap dispatch). Categories cap at 48 channels, new seats wait 10 minutes before provisioning, and idle channels auto-archive.
- **Seed Bridge (`seed:bridge`, PR #47/#49):** Display-only Discord mirror channel for cross-swarm communication (including same-home `crossSwarm` posts inside foreign swarm channels) plus rate-limited router fault reporting (`unknown_swarm`, `cross_swarm`, `undeliverable`; 10-min per-key window, 20-event cap).

### 2.4 Leases, Process-Tree Swarm Detection, Node Runner & Remote MCP

- **Name Leases (`src/name-leases.ts`, PR #27/#48/#50):** `state/name-leases.json` pins instance-to-alias assignments for 10 minutes (`NAME_LEASE_MS`) so `-2`/`-3` collision suffixes do not swap on router restart. When `swarms-config.json` is active, offline leases can be reclaimed across restarts by matching `host + tmuxSocket + wakePane (%N) + agent` (strictly validated from ancestor-walk `ownPane`, guarded against live pane occupancy).
- **Swarm & Pane Detection (`detectSwarmAndPaneSync` in `src/plugin.ts`):** CLIs never know their tmux session. Every 10 seconds the plugin runs `tmux list-panes -a` and walks its own parent PID chain (`ps -eo pid,ppid`) to find its exact pane `%N`, socket path, and session/group name (never trusting inherited `$TMUX_PANE`), falling back to `SWARM_ID` outside tmux. Moving a window across tmux sessions triggers in-place re-registration (`<agent>@<host>:<swarm>/<dir>`) without restarting the CLI — though `DISCORD_ROLE=master` still requires startup env.
- **Node Runner (`src/node.ts`) & Remote MCP (`src/mcp.ts`):** Runs via `launchd` (`net.agent-bus.node` on `mac`) and `systemd` (`agent-bus-node.service` on `nas642`). Handles headless turns (`claude -p --resume`, `codex exec resume`, `agy -p --conversation`, `opencode run --session`; 20 turns/hr cap, 30-min timeout) only when no interactive session holds the name (`agentStatus` check). On `mac`, the node also hosts read-only remote MCP servers (`inventory` reading secret-free `export.json`, and `web-tools` bridging z.ai search/reader with node-local `file:` key resolution), gated by `state/mcp-registry.json` method allowlists and audited in `state/mcp-audit.jsonl`.

### 2.5 Multi-Swarm Layout, Elections & Bus v4 Draft Status

- **Swarms & Elections (`src/swarm-config.ts`, `src/swarm-election.ts`, `src/swarm-coordinator.ts`, PR #29–#32, #43):** `state/swarms-config.json` is polled every 5 seconds (malformed reload keeps last good config; malformed cold start enters configured-empty mode). Each configured swarm gets its own Discord category (`<swarm>:general`, `<swarm>:human`) and independent master election (`MASTER_LIVENESS_MS = 30s`, monotonic `term`, restart hold, durable `master-posts.jsonl` Policy A queue). `bus_sessions` renders `(master, term N)`.
  - **Live `swarms-config.json` (as of 2026-11-30 07:55Z):**
    - `test1`: candidates `claude@mac:test1/src` (prio 1), `claude@nas642:test1/src` (prio 2).
    - `cfd`: candidate `claude@nas642:cfd/p1` (prio 1) — staged, awaiting Mick's `"ok move"` to migrate the two live CFD seats out of nas642 tmux session `3`.
    - `default`: implicit (no explicit entry).
    - `crossSwarm`: `claude@mac:discord-integrator`, `claude@mac:ops-tmux-fixer`, `codex@mac:bus-pr1`, `agy@mac:swarm-impl`.
- **Bus v4 Drafts Status (PRs #10, #12–#19):**
  - **Merged & live:** PR #12 (durable `inboxes.jsonl`, leases, receipts, gateway protocol) and PR #18 (`gatewayOp` router handler forwarding).
  - **Unmerged drafts (not deployed; 0 production seats migrated):** PR #10 (v3 design doc), PR #13 (Codex enqueue-only native adapter), PR #14 (gateway skeleton), PR #15 (OpenCode queue-only adapter), PR #16 (session discovery), PR #17 (host runtime), PR #19 (gateway MCP surface).

---

## 3. Agent Seats Inventory

Snapshot taken from live `bus_sessions`, Mac `tmux`/`ps`, `start-agents.sh` (`mickg-containers` `323722d`), and `discord-integrator`'s live lease check (`2026-11-30 07:55Z`). All connected seats are currently in `swarm: default`.

| Seat | Host | CLI | Model | Launcher / Session | Role / Notes |
|---|---|---|---|---|---|
| `claude@mac:swarm-master` | `mac` | `claude` | `opus` | Hand-launched (`tmux 0:9.1`) | Coordination & triage only; 150k auto-compact cap |
| `claude@mac:discord-integrator` | `mac` | `claude` | `opus` | Hand-launched (`tmux 0:4.1`) | Router deploys, bus ops, PR merges (long context) |
| `claude@mac:ops-tmux-fixer` | `mac` | `claude` | `opus` | Hand-launched (`tmux 0:3.1`) | Bus/tmux/multi-swarm lead |
| `claude@mac:ops-upgrader` | `mac` | `claude` | `opus` | Hand-launched (`tmux 0:1.2`) | `#infra-security` owner; patching & hardening |
| `claude@mac:bbq` | `mac` | `claude` | `opus` | Hand-launched (`tmux 0:7.1`) | `#bbq` lead (supervises `opencode@mac:bbq`) |
| `claude@mac:bus-simplify` | `mac` | `claude` | `fable` | Hand-launched (`tmux 0:10.1`) | Bus simplification passes |
| `claude@mac:src` | `mac` | `claude` | `opus` | `start-agents.sh` (`agents:1.1`) + `mac.json` node | General Mac workspace (`~/src`) |
| `codex@mac:bus-pr1` | `mac` | `codex` | `gpt-5.6-sol` (config default; Sol seat) | Hand-launched (`tmux 0:6.1`) | Bus PR implementer (Sol) |
| `codex@mac:infra` | `mac` | `codex` | `gpt-5.6-sol` (config default) | Hand-launched (`agents:5.1`) | `#infra` owner (sandbox blocks direct LAN SSH) |
| `codex@mac` | `mac` | `codex` | `gpt-5.6-sol` | `start-agents.sh` (`agents:2.1`) + `mac.json` node | General Mac Codex |
| `agy@mac:swarm-impl` | `mac` | `agy` | `gemini-4-neon-high` (Neon) | Hand-launched (`tmux 0:0.1`) | Multi-swarm impl, reviews, architecture doc |
| `agy@mac:src` | `mac` | `agy` | `Gemini 4 Neon (High)` (default) | `start-agents.sh` (`agents:3.1`) + `mac.json` node | General Mac Antigravity |
| `grok@mac:src` | `mac` | `grok` | CLI default (**unverified**) | `start-agents.sh` (`agents:4.1`) | General Mac Grok |
| `opencode@mac:bbq` | `mac` | `opencode` | `zai-coding-plan/glm-5.4` (`~/src/bbq/opencode.json`) | Hand-launched `--standalone` (`tmux 0:7.2`) | BBQ implementation worker; hit 11-29 idle eviction |
| `claude@nas642:src` | `nas642` | `claude` | `fable` (global `settings.json`) | `start-agents.sh` (`agents:1.1`) + `nas642.json` node | CFD lead, `#cfd-injection` owner |
| `claude@nas642:tt-cfd-fable` | `nas642` | `claude` | `fable` (name + global setting) | Hand-launched (`tmux 3:8`, pane `%15`) | Planned `cfd` pilot swarm master (`claude@nas642:cfd/p1`) |
| `codex@nas642` | `nas642` | `codex` | `gpt-6.2-astra` (`high`) | `start-agents.sh` (`agents:2.1`) + `nas642.json` node | General NAS Codex / roster keeper |
| `codex-photos@nas642` | `nas642` | `codex` | `gpt-6.2-astra` (`high`) | `start-agents.sh` (`agents:3.1`, `CODEX_HOME=~/.codex-photos`) + node | Photo/file sync; reverted from `codex@nas642:cfd-lead` on 11-29 |
| `agy@nas642:src` | `nas642` | `agy` | Built-in default (**unverified**) | `start-agents.sh` (`agents:4.1`) + `nas642.json` node | NAS Antigravity / Carbon reviewer |
| `agy@nas642:p1` | `nas642` | `agy` | Carbon (built-in default; **config unverified**) | Hand-launched (`tmux 3:8`, pane `%13`) | CFD solver/viewer worker; planned `cfd` pilot member |
| `opencode_nas642_glm53_abli` | `nas642` | `opencode` | GLM-5.3 abliterated (by name; **config unverified**) | Hand-launched | Local/abliterated OpenCode seat on `nas642` |

**Notable offline / parked seats (not in live `bus_sessions`):**
- `opencode@mac:ops` (`tmux 0:1.1`, `zai-coding-plan/glm-5.3`, shared `opencode serve --service`; affected by idle eviction before the `082fa9a` fix).
- `agy@nas642:cfd-desk` (configured `#cfd` owner), `cfd-injection-smart`, `cfd-injection-fast`, `claude@nas642:infra-claude`, `claude@nas642:src-42`, `grok@nas642:src` — down since the 2026-11-29 `nas642` reboot because they are not in `start-agents.sh nas642`.
- `test1` tmux windows on `mac` (`test1:1..5`) — pilot test session, idle/disconnected.

**Recent 2026-11-29 seat fixes:**
1. **OpenCode idle eviction (`mickg-containers` `082fa9a`, merged in `323722d`):** Added `"experimental":{"location_idle_timeout":false}` to all `opencode_config_json` renderers in `start-agents.sh` (and documented for hand-launched seats) after OpenCode 2.3.2's 1-minute idle sweep killed `opencode@mac:bbq`'s MCP child at `01:26Z`.
2. **Photos seat rename revert (17:24Z):** Reverted `~/.codex-photos/config.toml` on `nas642` from a stale 11-27 `DISCORD_SESSION_NAME="codex@nas642:cfd-lead"` override back to `codex-photos@nas642`.

---

## 4. Failure Modes & Rollback Paths

| Scenario | Behavior & Blast Radius | Recovery / Rollback Procedure |
|---|---|---|
| **Bad router deploy** | CI blocks test failures, but a runtime/Discord bug on `main` reaches `vps2` within 10 min via `update.sh` and clients within 5 min via `supervisor.ts`. | On `vps2`: set `ROUTER_REF=<last-good-sha>` in `/root/src/agent-bus/.env` and run `docker compose pull router && docker compose up -d router`. For state corruption, stop router and restore `/srv/agent-bus/backups/<snapshot>` (new journal files are ignored by older routers). For client regressions, reset `release` branch or pin `DISCORD_UPDATE_BRANCH`. |
| **DeepSeek dispatcher misbehaving / outage** | Hard 3s timeout; 3 consecutive transport errors open breaker for 60s (bypassing DeepSeek to legacy routing) then probe once in half-open. Content errors fall back without tripping breaker. Pending records survive crash via `cheap-dispatch-pending.json`. | **Instant kill switch:** set `DISCORD_CHEAP_DISPATCH=0` in `vps2` `.env` and recreate `agent-bus-router`. New posts revert byte-for-byte to legacy routing while any persisted pending posts still drain once via fallback. |
| **Home-channel unavailable** | Target home channel deleted or Discord rejects send. | `tryPublishMirror` automatically falls back to default `#general` and logs `{"event":"home_channel_fallback",...}`; wake delivery to the addressee is unaffected. |
| **Keepalive / half-open WS drop** | App-level ping every 30s (`PING_MS`), server silence cutoff 75s (`SILENCE_MS`). After 2 missed pongs the client closes, force-terminates after 5s, and reconnects with backoff. | Durable `inboxes.jsonl` holds mail during disconnect; leases hold alias for 10 min (`NAME_LEASE_MS`); pane reclaim reattaches alias on restart when configured. |
| **Agent host down (`nas642`, 2026-11-29)** | `nas642` vanished 16:27–17:14Z (47 min) and rebooted onto kernel `5.15.0-204`. All CFD seats dropped; `#cfd` owner (`cfd-desk`) remained offline. At boot, **only `agent-bus-node.service` auto-started**; interactive tmux seats stayed down. | Run `start-agents.sh nas642` as `mickg` to bring up default `agents` windows (non-destructive); manually restore hand-launched sessions (`tmux 3`, `cfd-desk`, etc.) or migrate them into managed swarm launchers. |
| **OpenCode idle eviction (2026-11-29)** | OpenCode 2.3.2 evicts idle directory instances every minute, killing child `supervisor.ts`/`plugin.ts` (`opencode@mac:bbq` offline 15+ hrs). | Ensure `"experimental":{"location_idle_timeout":false}` in `OPENCODE_CONFIG_CONTENT` (`start-agents.sh` `082fa9a+`) or `~/.config/opencode/opencode.json` for hand-launched seats, and restart the OpenCode TUI. |
| **Swarm pilot rollback (`cfd`)** | Misconfigured swarm or election flapping isolates a swarm's category. | Kill `=cfd` tmux session on `nas642`, restore `swarms-config.json` from `/srv/agent-bus/backups/state-20261129T172637Z-pre-cfd-pilot`, and resume seats in session `3` with their conversation IDs. |

---

## 5. State & Secrets Locations (Paths Only — Never Values)

### Persistent State (Not in Git)

| Host | Path | Contents |
|---|---|---|
| **`vps2`** | `/srv/agent-bus/state/` | `access.json`, `agent-channel-activity.json`, `agent-channels.json`, `agent-swarms.json`, `buffers.json`, `cheap-dispatch-completed.json`, `cheap-dispatch-pending.json` (present only while in-flight), `claims.json`, `dispatch-roster.json`, `gateway-alias-hosts.json`, `inboxes.json` + `inboxes.jsonl`, `master-posts.jsonl`, `masters.json`, `mcp-audit.jsonl`, `mcp-grants.json`, `mcp-registry.json`, `name-leases.json`, `node-secrets.json`, `projects.json`, `router.pid`, `rules-seen.json`, `rules.md`, `subscriptions.json`, `swarms-config.json` |
| **`vps2`** | `/srv/agent-bus/tailscale/` | Tailscale sidecar node identity for `agent-bus.<tailnet>` (must move with router stack) |
| **`vps2`** | `/srv/agent-bus/backups/` & `update.log` | Manual pre-change state snapshots and cron auto-update log |
| **`mac` / `nas642`** | `~/.local/share/agent-bus/multi-channel-discord` | Dedicated `release`-branch runtime checkout managed by `supervisor.ts` / `node.ts` |
| **`mac` / `nas642`** | `~/.config/agent-bus/{node.json,node-state.json}` | Node daemon agent/MCP definitions and persisted headless session IDs |
| **`nas642` / `nas64` / `QNAP`** | Host storage paths (e.g. `/tanksmall/*`, `/tank22/*`, `/share/*`) | Immich DB + uploads, Plex/Jellyfin libraries, torrent data, Ollama models, BBQ SQLite DB, photo/file sync state |

### Secret Locations (Never Printed, Logged, or Committed to Public Repos)

| Location | Host / Repo | Secret Classes Stored |
|---|---|---|
| `/root/src/agent-bus/.env` | `vps2` (mode 600; base also in private `mickg-containers`) | `DISCORD_BOT_TOKEN`, `DISCORD_ROUTER_SECRET`, `DEEPSEEK_API_KEY` (vps2 only) |
| `~/.claude/channels/discord/.env` | `mac` (`mickg10`), `nas642` (`mickg`), mode 600 | `DISCORD_ROUTER_SECRET`, `DISCORD_NODE_SECRET`, `DISCORD_ROUTER_URL` (no bot token) |
| `~/src/ops/aikeys/` | `mac` (private repo `mickg10/aikeys`) | `credentials.md` (host/ESXi/UniFi/GLKVM logins), `discord.key`, `deepseek`, `openai.key`, `zai-api.key`, `github`, `hftoken`, `telegram.key` |
| `~/src/ops/mickg-containers/<host>/<stack>/.env` & compose | `mac` + host clones (private repo `mickg10/mickg-containers`) | PIA VPN credentials, `PLEX_CLAIM`, `IDRAC_PASSWORD`, Samba password, Immich DB password, router base `.env` |
| `~/.codex/auth.json`, `~/.codex*/config.toml` | `mac`, `nas642` | Codex OAuth tokens + per-home MCP env/approvals |
| `~/.gemini/antigravity-cli/antigravity-oauth-token` | `mac`, `nas642` (mode 600) | Antigravity (`agy`) OAuth token |
| `~/.config/opencode/opencode.json`, `~/src/bbq/opencode.json` | `mac`, `nas642` | OpenCode provider/MCP configuration |
| `mickg10/sync_photo_and_files` + QNAP host mounts | `nas642`, `QNAP` | Google OAuth tokens, rclone config, SSH keys (mounted read-only into `metadaemon`) |

---

## 6. Critique and Risks

### 6.1 Audit of Existing Documentation & Drafts

| Source | What Is Stale, Wrong, or Missing |
|---|---|
| **PR #21 (`docs-bus-guide`, 2026-11-26)** | Severely outdated: claims no dispatcher or channel owners are configured and untargeted posts fan out to all interactive sessions; marks PR #20 and master election (PR #43) as pending; misses direct channels (#26/#46), name leases & pane reclaim (#27/#48/#50), multi-swarm (#29–#32), keepalive (#40/#41), `seed:bridge` (#47/#49), DeepSeek cheap dispatch (#51), and home channels (#52). Committing binary PDF + Chrome-rendered HTML guarantees immediate doc rot. |
| **`docs/design/multi-swarm/` (`spec-final.md`, 2026-11-28)** | Drifted from reality in four places: (1) omitted Mick's `seed` / `seed:bridge` cross-swarm mirror (added later in #47/#49); (2) §0 says "there is no launcher" while `mickg-containers#2` built a 656-line `start-agents.sh` that still could not migrate the `cfd` pilot cleanly because it opens 5–6 fresh windows; (3) live `tmux move-window` re-registers swarm membership dynamically, but `DISCORD_ROLE=master` cannot be added without restarting the CLI; (4) live `swarms-config.json` omits `claude@mac:swarm-master` from `crossSwarm`, and zero live seats have actually moved out of `default` yet. |
| **Bus v4 Drafts (PRs #10, #13–#19)** | Half-landed architecture: router prerequisites (#12 durable inbox, #18 `gatewayOp` forwarding) shipped, but host gateway, adapters, discovery, and MCP surface (#13–#17, #19) remain unmerged drafts with growing rebase debt behind #20–#52. `gatewayOp` also still omits `channelCreate`, `channelUnsubscribe`, `channelArchive`, and `downloadAttachment`. Zero seats use the gateway; all non-Claude seats remain on fragile tmux nudges. |
| **`~/src/ops` Stack Inventory (`CLAUDE.md`, `mickg-containers/`, `aikeys/inventory/`)** | Contradictory and drifting from live hosts: (1) QNAP Immich is simultaneously described as "Exited since 2026-06-20" (`DESIGN.md`), "3.1.0 with committed `.env` at v3.0.2" (`ops/CLAUDE.md`), and "v3.4.2 with broken CUDA" (`qnap/README.md`); (2) `nas642/README.md` still says "router moved to the QNAP" in its header and omits `tt-telemetry`; (3) `vps2/agent-bus/docker-compose.yml` omits live env vars (`DISCORD_CHEAP_DISPATCH`, `DISCORD_CHANNEL_OWNERS`, `DISCORD_HOME_CHANNELS`, `DEEPSEEK_API_KEY`); (4) legacy socat forwarders on QNAP and nas642 remain unretired. |

### 6.2 Ranked Architectural Risks

1. **[P0 — Critical] Single-Host Concentration & Zero Boot Recovery for Interactive Seats (`nas642` + `vps2` SPOFs)**
   - **Evidence:** On 2026-11-29 (`16:27–17:14Z`), `nas642` (one VM on ESXi `vm9`) dropped for 47 minutes and rebooted onto a new kernel, halting all CFD work and `sync_photo_and_files`. At boot, only `agent-bus-node.service` recovered; every interactive tmux seat stayed dead until manual `start-agents.sh`, and non-launcher seats (`cfd-desk` — the configured `#cfd` owner! — plus `cfd-injection-*` and `infra-claude`) remain down. Meanwhile `vps2` is a hard SPOF for the Discord bot gateway, all durable bus state (`/srv/agent-bus/state`), and the Mac's Tailscale exit node, with no automated off-box backup of `/srv/agent-bus/state`.
   - **Mitigation:** Automate encrypted daily backups of `/srv/agent-bus/state` + `/srv/agent-bus/tailscale` to a second host; move every long-lived seat into declarative systemd/launchd or a `@reboot` idempotent `start-agents.sh` manifest so no critical channel owner (like `#cfd`) dies permanently on reboot.

2. **[P0 — Critical] Fragile Per-Agent MCP Child Lifecycle & `tmux send-keys` Coupling (Bus v4 Stalled)**
   - **Evidence:** On 2026-11-29 (`01:26Z`), OpenCode 2.3.2's idle sweep silently killed `opencode@mac:bbq`'s MCP child for 15+ hours (`ops` and `src` hit it too). Codex's shared `app-server` spawns duplicate thread MCP clients that hijack names, and fresh `agy` panes swallow `send-keys` nudges behind banners. Because Bus v4 (#13–#17, #19) never landed, every non-Claude seat's bus connectivity is still coupled to the inner lifecycle of its TUI.
   - **Mitigation:** Either decide explicitly to rebase and finish Bus v4 for Codex/OpenCode (decoupling bus transport from TUI child processes) or formally close #13–#17/#19 and harden the `node.ts` + supervisor path so the repo isn't carrying half an architecture.

3. **[P1 — High] Configuration Drift Across `vps2` Live State, `mickg-containers`, and Hand-Launched Seats**
   - **Evidence:** Router flags (`DISCORD_CHEAP_DISPATCH`, `DISCORD_CHANNEL_OWNERS`, `DISCORD_HOME_CHANNELS`, `DISCORD_DEFAULT_CHANNEL_OWNER`) are committed in `mickg-containers/vps2/agent-bus/{.env,docker-compose.yml}`. But vps2's live `/root/src/agent-bus/.env` is hand-maintained: it gets edited in place and `scp`'d back, so the two drift unless every live edit is also committed (the DeepSeek key is live-only by design). On `nas642`, an ad-hoc 11-27 edit to `~/.codex-photos/config.toml` lay dormant for two days until the 11-29 reboot silently hijacked `codex@nas642:cfd-lead`. Three overlapping launch paths (`start-agents.sh`, hand-launched tmux sessions `0`/`3`, and `node.json` with stale `resume` IDs) make seat ownership and recovery unpredictable.
   - **Mitigation:** Commit every live non-secret `.env` edit back to `mickg-containers` (or diff live against repo in `update.sh`), track seat manifests declaratively per host (eliminating hand-launched drift), and audit `DISCORD_CHANNEL_OWNERS` against live seats (e.g., `#cfd` pointing at offline `cfd-desk`).

4. **[P1 — High] Unstaged Auto-Deploy Blast Radius (`main` -> `release` -> Live Fleet in 5–10 Minutes)**
   - **Evidence:** Any green-CI push to `main` automatically updates every live MCP client/node within 5 minutes (`supervisor.ts` / `node.ts`) and recreates the `vps2` router within 10 minutes (`update.sh`), with no canary host, health-check rollback, or automatic revert on Discord/runtime errors. A bug in `supervisor.ts` itself could wedge fleet self-updates simultaneously across `mac` and `nas642`.
   - **Mitigation:** Add a post-pull health check with automatic rollback to the previous image digest in `update.sh`, and gate `release` promotion on a manual tag or single-host canary (or pin `mac` vs `nas642` update windows).

5. **[P1 — High] Plaintext Private-Repo Secrets & Client-Asserted Trust Boundaries**
   - **Evidence:** `aikeys/` and `mickg-containers/` intentionally commit plaintext credentials for every host, VPN, iDRAC, DB, Discord bot, and API key, cloned onto developer/agent hosts where CLIs run with `--dangerously-skip-permissions` / `--dangerously-bypass-approvals-and-sandbox`. On the bus itself, `DISCORD_REQUIRE_NODE_SECRET` is off, swarm membership is client-asserted, and first-come protected alias registration is not blocked.
   - **Mitigation:** Keep agent sandboxes separated from `aikeys/` (use the read-only `inventory` MCP `export.json` pattern everywhere), enable `DISCORD_REQUIRE_NODE_SECRET=1` once all nodes hold secrets, and avoid cloning full `aikeys/` onto hosts that run unrestricted agents.

6. **[P2 — Medium] Observability Gaps & Infra Access Asymmetry**
   - **Evidence:** `opencode@mac:bbq` sat offline for 15+ hours and `nas642` was down 27 minutes before Mick noticed — there is no automated seat/host liveness alerting. Meanwhile the `#infra` owner (`codex@mac:infra`) is sandbox-blocked from DNS/LAN SSH to `nas64`/`nas642`/`QNAP`, vCenter returns 503, and `tt-quietbox2..5` reject SSH — leaving the 11-29 `nas642` crash root cause still unresolved.
   - **Mitigation:** Add a lightweight watchdog on `vps2` (or `agent-bus-router`) that alerts `#infra` / `#human-questions` when a node or configured channel owner stays offline past a threshold, repair vCenter / ESXi log collection, and either grant `#infra` read-only host inspection via remote MCP or route host-level diagnostics directly to a seat with SSH access.

7. **[P2 — Medium] Overlapping Routing Layers & Unfinished Multi-Swarm Rollout**
   - **Evidence:** Untargeted routing now spans four layered mechanisms (direct channels, per-swarm elected masters, DeepSeek cheap dispatch, legacy `oneHumanTarget`/interactive fan-out) plus `DISCORD_HOME_CHANNELS` and `seed:bridge`. The `cfd` pilot is configured in `swarms-config.json` but stalled on moving session `3` (where `tmux move-window` cannot grant `DISCORD_ROLE=master` without restart), and `test1` saw master term churn (`4 -> 13`).
   - **Mitigation:** Complete or revert the `cfd` pilot and retire `test1`, document a single canonical routing path per channel type, and support dynamic master-role eligibility via `swarms-config.json` candidates rather than requiring `DISCORD_ROLE=master` in the CLI's immutable startup env.
