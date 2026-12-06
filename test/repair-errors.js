import test from 'tape'
import { cluster, until, roles } from './helper.js'
import { engines } from './fixtures/engine.js'
import * as Err from '../src/error.js'

for (const request of ['repair_request', 'repair_report']) {
  test(`a local append failure while handling ${request} stops the donor`, async t => {
    let donor
    let held
    let hold = true
    const c = cluster({
      opts: { electionTimeout: 500, appendTimeout: 2000 },
      transport({ to, message, deliver }) {
        if (hold && to === donor && message.type === request) {
          held ??= deliver
          return false
        }
      },
    })
    try {
      await c.open()
      const leader = c.leader()
      donor = leader.id
      const owners = c.nodes.get(donor)
      await until(() => owners.procA.engine.admitted.size === 3, 'initial members admitted')
      await leader.append(Buffer.from([7]))
      await c.settled()
      const target = c.ids.find(id => id !== donor)
      await c.restart(target)
      await until(() => held, 'repair request held')
      let command
      const isReport = request === 'repair_report'
      if (isReport) {
        await until(() => roles.every(role => owners[role].engine.repair?.image), 'donor snapshot captured')
        command = leader.append(Buffer.from([2])).catch(error => error)
        await until(() => roles.every(role => owners[role].engine.commands.length === 1), 'command queued behind repair')
      }
      // Both independent Procs encounter the same local failure, so Gate's
      // output comparison cannot substitute for fatal error propagation.
      const seq = isReport ? 4 : 3
      for (const role of roles) owners[role].store.db.exec(`
        CREATE TEMP TRIGGER fail_repair_append BEFORE INSERT ON raft_log WHEN NEW.seq = ${seq}
        BEGIN SELECT RAISE(ABORT, 'test repair append failure'); END
      `)
      hold = false
      held()
      await until(() => !leader.isOpen, 'local append failure stops donor')
      t.ok(c.errors.some(({ id, role, error }) => id === donor && role === 'gate' &&
        error.code === Err.SQLITE_ERROR && error.message.includes('test repair append failure')),
      'Gate receives the local SQLite failure')
      t.notOk(c.warnings.some(({ id, error }) => id === donor &&
        error.message.includes('test repair append failure')), 'the failure is not downgraded to a peer warning')
      if (command) t.equal((await command).code, Err.SQLITE_ERROR,
        'queued append fails with the local error instead of waiting for its deadline')
    } finally { await c.close() }
    t.end()
  })
}

test('expected repair request rejections remain peer errors', t => {
  const f = engines()
  try {
    f.input('a', engine => engine.voteSelf())
    f.flush()
    f.submit('a', [1])
    const repairNonce = '1'.repeat(16)
    const cases = [
      ['a', { type: 'repair_read', seq: 2n, source: 'ram', start: 0, count: 0, repairNonce }, Err.RPC_ILLEGAL],
      ['a', { type: 'repair_status', seq: 2n, repairNonce }, Err.REPAIR_FAILED],
      ['c', { type: 'repair_request', repairNonce }, Err.NOT_LEADER],
    ]
    for (const [to, message, expected] of cases) {
      let replyError
      f.input('b', engine => engine.request(to, message, engine.rpcTimeout,
        error => { replyError = error }))
      f.flush()
      t.equal(replyError?.code, expected)
      t.equal(f.nodes.get(to).engine.fatalError, null, 'ordinary rejection does not stop the member')
    }
  } finally { f.close() }
  t.end()
})
