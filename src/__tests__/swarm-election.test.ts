import { expect, test } from 'bun:test'
import { MASTER_LIVENESS_MS, SwarmElection, type MasterCandidate, type MasterRecord } from '../swarm-election.js'

interface Connection { id: string }
const priorities: MasterCandidate[] = [{ alias: 'primary', priority: 1 }, { alias: 'standby', priority: 2 }]

function fixture(initial = new Map<string, MasterRecord>(), startedAt = 0) {
  const log: string[] = []
  const allowlist = new Map<string, MasterCandidate[]>([['cfd', [...priorities]], ['bus', [...priorities]]])
  const build = (time: number) => new SwarmElection<Connection>({
    candidates: swarm => allowlist.get(swarm) ?? [],
    load: swarm => initial.get(swarm),
    save: (swarm, record) => { initial.set(swarm, record); log.push(`save:${swarm}:${record.term}`) },
    change: (swarm, record) => log.push(`announce:${swarm}:${record.term}`),
    fence: connection => log.push('fence:' + connection.id),
  }, time)
  return { election: build(startedAt), build, log, allowlist, records: initial }
}

test('separate swarms can elect the same alias, and expiry fences before promotion', () => {
  const { election, log, records } = fixture()
  const cfd = { id: 'cfd-primary' }, standby = { id: 'cfd-standby' }, bus = { id: 'bus-primary' }
  expect(election.register('cfd', 'primary', cfd, 0)).toMatchObject({ state: 'master', alias: 'primary', term: 1 })
  election.register('cfd', 'standby', standby, 1)
  election.register('bus', 'primary', bus, 2)
  election.pong(standby, 10_000)
  election.pong(bus, 10_000)

  expect(election.view('cfd', MASTER_LIVENESS_MS - 1)).toMatchObject({ alias: 'primary', term: 1 })
  election.pong(cfd, MASTER_LIVENESS_MS)
  expect(election.view('cfd', MASTER_LIVENESS_MS)).toMatchObject({ alias: 'standby', term: 2 })
  expect(log.slice(-3)).toEqual(['fence:cfd-primary', 'save:cfd:2', 'announce:cfd:2'])
  expect(records.get('bus')).toEqual({ master: 'primary', term: 1 })
  expect(() => election.authorize('cfd', cfd, 1, MASTER_LIVENESS_MS)).toThrow('stale_term')
  expect(() => election.register('cfd', 'primary', cfd, MASTER_LIVENESS_MS)).toThrow('fenced_connection')
})

test('restart holds the recorded master and term even when standby arrives first', () => {
  const { election, log } = fixture(new Map([
    ['cfd', { master: 'primary', term: 7 }], ['bus', { master: 'standby', term: 9 }],
  ]), 100)
  const cfdStandby = { id: 'cfd-standby' }, cfdOld = { id: 'cfd-old' }, busStandby = { id: 'bus-standby' }
  expect(election.register('cfd', 'standby', cfdStandby, 500)).toEqual({ state: 'restart-hold', alias: 'primary', term: 7 })
  expect(election.view('bus', 600)).toEqual({ state: 'restart-hold', alias: 'standby', term: 9 })
  expect(election.register('bus', 'primary', busStandby, 650)).toMatchObject({ state: 'restart-hold', term: 9 })
  expect(election.register('cfd', 'primary', cfdOld, 700)).toMatchObject({ state: 'master', term: 7, connection: cfdOld })
  expect(log).toEqual([])
  expect(election.view('bus', 100 + MASTER_LIVENESS_MS)).toMatchObject({ state: 'master', alias: 'primary', term: 10 })
  expect(log).toEqual(['save:bus:10', 'announce:bus:10'])
})

test('a returning high-priority candidate stays standby and an old term cannot regain authority', () => {
  const { election } = fixture()
  const old = { id: 'old-primary' }, backup = { id: 'backup' }, returned = { id: 'new-primary' }
  election.register('cfd', 'primary', old, 0)
  election.register('cfd', 'standby', backup, 1)
  election.disconnect(old, 2)
  expect(election.register('cfd', 'primary', returned, 3)).toMatchObject({ alias: 'standby', term: 2 })
  election.demote('cfd', 'standby', 4)
  expect(election.view('cfd', 4)).toMatchObject({ alias: 'primary', term: 3 })
  expect(() => election.authorize('cfd', returned, 1, 4)).toThrow('stale_term')
  expect(() => election.authorize('cfd', returned, 3, 4)).not.toThrow()
})

test('demoting the sole master preserves the vacant term across restart', () => {
  const { election, build, records, allowlist, log } = fixture()
  expect(() => election.register('cfd', 'unknown', { id: 'unlisted' }, 0)).toThrow('not_master_candidate')
  const incumbent = { id: 'cfd-master' }, bus = { id: 'bus-master' }
  election.register('cfd', 'primary', incumbent, 1)
  election.register('bus', 'primary', bus, 2)
  expect(() => election.register('cfd', 'primary', bus, 3)).toThrow('cross_swarm')
  expect(election.demote('cfd', 'primary', 4)).toEqual({ state: 'vacant', term: 2 })
  expect(records.get('cfd')).toEqual({ master: null, term: 2 })

  const rebooted = build(5)
  expect(rebooted.view('cfd', 5)).toEqual({ state: 'vacant', term: 2 })
  const replacement = { id: 'replacement' }
  rebooted.register('cfd', 'standby', replacement, 6)
  allowlist.set('cfd', [])
  expect(rebooted.view('cfd', 7)).toEqual({ state: 'vacant', term: 4 })
  expect(log.slice(-3)).toEqual(['fence:replacement', 'save:cfd:4', 'announce:cfd:4'])
  expect(records.get('bus')).toEqual({ master: 'primary', term: 1 })
})
