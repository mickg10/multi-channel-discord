import { readFileSync, writeFileSync } from 'node:fs'
import { homedir } from 'node:os'
import { join } from 'node:path'
import { DEFAULT_DISPATCH_OWNER, DISPATCH_ROSTER, DispatchModel, isDispatchContext } from '../src/cheap-dispatch.js'

interface Row { n: number; ts: number | string; ch: string; text: string; cls: string; gt: string; how: string; era: boolean; tagged: boolean }
interface Message { ch: string; t: number | string; author: string; content: string }
interface Recording { n: number; j: unknown; u: unknown; lat: number }

const [mode, evalDir = join(homedir(), 'src/swarm-master/handoff/dispatch-eval'), output = 'res_cheap_dispatch.json'] = process.argv.slice(2)
if (mode !== '--recorded' && mode !== '--live') {
  process.stderr.write('Usage: bun scripts/replay-cheap-dispatch.ts --recorded|--live [eval-directory] [output.json]\n')
  process.exit(2)
}
const read = <T>(file: string): T => JSON.parse(readFileSync(join(evalDir, file), 'utf8')) as T
const rows = read<Row[]>('rows.json')
const messages = read<Message[]>('msgs.json')
const archived = mode === '--recorded' ? new Map(read<Recording[]>('res_dsoff.json').map(row => [row.n, row])) : undefined
const key = mode === '--live' ? readFileSync(join(homedir(), 'src/ops/aikeys/deepseek'), 'utf8').trim().split(/\s+/).at(-1) : 'recorded'
const known = new Set(Object.keys(DISPATCH_ROSTER))
const results: Recording[] = []
const sample = rows.filter(row => row.era && !row.tagged && (!archived || archived.has(row.n)))
for (const row of sample) {
  const recent = messages.filter(message => message.ch === row.ch && message.t < row.ts &&
    message.author === 'mickbot' && isDispatchContext(message.content))
    .sort((a, b) => a.t < b.t ? -1 : a.t > b.t ? 1 : 0)
    .slice(-2).map(message => message.content)
  const recorded = archived?.get(row.n)
  const model = new DispatchModel({
    key, log: () => {},
    ...(recorded && { fetch: async () => Response.json({
      choices: [{ message: { content: JSON.stringify(recorded.j) } }], usage: recorded.u,
    }) }),
  })
  const result = model.precheck(row.text, recent) ??
    await model.choose({ text: row.text, channel: row.ch, roles: DISPATCH_ROSTER, known, recent, fallback: DEFAULT_DISPATCH_OWNER })
  results.push({ n: row.n, j: result.decision, u: result.usage ?? {}, lat: result.latencyMs / 1000 })
}
writeFileSync(output, JSON.stringify(results) + '\n', { mode: 0o600 })
process.stdout.write(`Wrote ${results.length} decisions to ${output}\n`)
