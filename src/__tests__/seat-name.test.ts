import { describe, test, expect } from 'bun:test'
import { seatByLeadingName } from '../ws.js'

const pool = [
  'opencode@nas642:catalyst-router',
  'codex-photos@nas642:catalyst-astra',
  'codex-photos@nas642:catalyst-astra-nick',
  'agy@nas642:catalyst-carbon',
  'agy@nas642:catalyst-carbon-opt',
  'agy@nas642:catalyst-neon',
  'claude@nas642:catalyst-fable',
  'grok@nas642:catalyst-grok',
]

describe('seatByLeadingName', () => {
  test.each([
    ['Neon - even a 100ms solve is fine', 'agy@nas642:catalyst-neon'],
    ['neon, check this', 'agy@nas642:catalyst-neon'],
    ['NEON: check this', 'agy@nas642:catalyst-neon'],
    ['Neon — check this', 'agy@nas642:catalyst-neon'],
    ['To neon: check this', 'agy@nas642:catalyst-neon'],
    ['to Neon check this', 'agy@nas642:catalyst-neon'],
    ['@neon check this', 'agy@nas642:catalyst-neon'],
    ['Astra, what are we testing', 'codex-photos@nas642:catalyst-astra'],
    ['astra-nick - what are we testing', 'codex-photos@nas642:catalyst-astra-nick'],
    ['Nick - what are we testing', 'codex-photos@nas642:catalyst-astra-nick'],
    ['carbon - go', 'agy@nas642:catalyst-carbon'],
    ['carbon-opt - go', 'agy@nas642:catalyst-carbon-opt'],
    ['catalyst-grok: go', 'grok@nas642:catalyst-grok'],
  ])('%s', (text, want) => {
    expect(seatByLeadingName(text, pool)).toBe(want)
  })

  test.each([
    'Neon is too slow, everyone look',
    'neonatal data first',
    'neon-x - go',
    'what does neon think?',
    'catalyst - everyone',
    'To test this, run it twice',
    'astra-nicky - go',
  ])('no seat for %s', text => {
    expect(seatByLeadingName(text, pool)).toBeUndefined()
  })

  test('a short name shared by two seats names neither', () => {
    expect(seatByLeadingName('neon - go', ['agy@a:paper-neon', 'agy@b:catalyst-neon'])).toBeUndefined()
    expect(seatByLeadingName('paper-neon - go', ['agy@a:paper-neon', 'agy@b:catalyst-neon'])).toBe('agy@a:paper-neon')
  })
})
