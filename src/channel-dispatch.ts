import { mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs'
import { dirname, join } from 'node:path'

export type ChannelDispatchMode = 'on' | 'off'

export class ChannelDispatch {
  private modes = new Map<string, ChannelDispatchMode>()

  constructor(
    private readonly seats: ReadonlyMap<string, string>,
    readonly admins: ReadonlySet<string> = new Set(),
    private readonly file?: string,
  ) {
    if (!file) return
    let raw: string
    try {
      raw = readFileSync(file, 'utf8')
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') return
      throw error
    }
    const state: unknown = JSON.parse(raw)
    if (!state || typeof state !== 'object' || Array.isArray(state)) throw new Error('invalid channel dispatcher state')
    for (const [channel, mode] of Object.entries(state)) {
      if (mode !== 'on' && mode !== 'off') throw new Error('invalid channel dispatcher mode')
      this.modes.set(channel, mode)
    }
  }

  static inStateDir(stateDir: string, seats: ReadonlyMap<string, string>, admins: ReadonlySet<string>): ChannelDispatch {
    return new ChannelDispatch(seats, admins, join(stateDir, 'channel-dispatch.json'))
  }

  seat(channel: string): string | undefined {
    return this.seats.get(channel)
  }

  aliases(): Iterable<string> {
    return this.seats.values()
  }

  mode(channel: string): ChannelDispatchMode {
    return this.modes.get(channel) ?? 'on'
  }

  set(channel: string, mode: ChannelDispatchMode): void {
    const next = new Map(this.modes).set(channel, mode)
    if (this.file) {
      mkdirSync(dirname(this.file), { recursive: true })
      const tmp = this.file + '.tmp'
      writeFileSync(tmp, JSON.stringify(Object.fromEntries(next)) + '\n', { mode: 0o600 })
      renameSync(tmp, this.file)
    }
    this.modes = next
  }
}
