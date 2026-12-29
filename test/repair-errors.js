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

test('repair hardening: applyControl guards, pumpLeader guards, and RepairTarget seq validation', t => {
  const f = engines()
  try {
    f.input('a', engine => engine.voteSelf())
    f.flush()
    const leader = f.nodes.get('a').engine
    const repairNonce = 'a'.repeat(16)
    const marker = { type: 'repair_begin', target: 'c', repairNonce }

    // 1. applyControl rejects seq === 0n and pendingCommand !== null.
    t.throws(
      () => f.input('a', engine => engine.applyControl({ term: engine.term }, 0n, Buffer.alloc(16), marker)),
      err => err.code === Err.MONSTER_CORRUPT,
      'applyControl rejects repair_begin at seq 0',
    )
    leader.pendingCommand = { cmdSeq: 1n, localDigest: Buffer.alloc(16), values: [] }
    t.throws(
      () => f.input('a', engine => engine.applyControl({ term: engine.term }, 2n, Buffer.alloc(16), marker)),
      err => err.code === Err.MONSTER_CORRUPT,
      'applyControl rejects repair_begin while a CMD is pending',
    )
    leader.pendingCommand = null

    // 2. pumpLeader does not append repair_begin when repairState !== REPAIR_NONE or stopped.
    const seqBefore = leader.seq
    leader.repairState = Err.REPAIR_OUTSIDE
    leader.repair = {
      target: 'c', repairNonce, phase: 'queued', seq: null, image: null, reports: new Map(), timer: null,
    }
    f.input('a', engine => engine.pumpLeader())
    t.equal(leader.seq, seqBefore, 'pumpLeader does not append repair_begin when repairState is fenced')
    t.equal(leader.repair.phase, 'queued', 'queued repair stays queued while fenced')
    leader.repairState = Err.REPAIR_NONE
    leader.stopped = true
    f.input('a', engine => engine.pumpLeader())
    t.equal(leader.seq, seqBefore, 'pumpLeader does not append repair_begin when stopped')
    leader.stopped = false
    leader.repair = null

    // 3. RepairTarget warns with RPC_ILLEGAL and retries (without crashing Proc) on negative/mismatched seq.
    const targetNode = f.nodes.get('c')
    const run = leader.run
    const digest = Buffer.alloc(16, 1)
    const warnings = []
    targetNode.engine.warn = err => warnings.push(err)
    f.queue.length = 0
    f.input('c', engine => engine.repairTarget.start('a', { run }))
    const req1 = f.queue.find(item => item.from === 'c' && item.message.type === 'repair_request')
    t.ok(req1, 'target sends repair_request')
    f.queue.length = 0
    f.input('c', engine => engine.receive('a', {
      from: 'a', type: 'ack', cid: req1.message.cid, run, term: leader.term, seq: -1n, ready: false,
    }))
    t.equal(targetNode.engine.fatalError, null, 'negative seq on repair_request ACK does not crash target')
    t.equal(warnings.at(-1)?.code, Err.RPC_ILLEGAL, 'negative seq warns with RPC_ILLEGAL')
    t.ok(targetNode.engine.repairTarget.active?.retry !== null, 'negative seq schedules retry')
    targetNode.engine.repairTarget.close()
    f.queue.length = 0
    f.input('c', engine => engine.repairTarget.start('a', { run }))
    const req2 = f.queue.find(item => item.from === 'c' && item.message.type === 'repair_request')
    f.queue.length = 0
    f.input('c', engine => engine.receive('a', {
      from: 'a', type: 'ack', cid: req2.message.cid, run, term: leader.term, seq: 5n, ready: false,
    }))
    const statusReq = f.queue.find(item => item.from === 'c' && item.message.type === 'repair_status')
    t.ok(statusReq, 'target sends repair_status after valid repair_request ACK')
    warnings.length = 0
    f.input('c', engine => engine.receive('a', {
      from: 'a', type: 'ack', cid: statusReq.message.cid, run, term: leader.term,
      seq: 6n, ready: true, checkpointDigest: digest, db1Hash: digest,
      db1Pages: 1, repairPages: 1, ramSize: 0,
    }))
    t.equal(targetNode.engine.fatalError, null, 'mismatched seq on repair_status ACK does not crash target')
    t.equal(warnings.at(-1)?.code, Err.RPC_ILLEGAL, 'mismatched seq warns with RPC_ILLEGAL')
    t.ok(targetNode.engine.repairTarget.active?.retry !== null, 'mismatched seq schedules retry')
  } finally { f.close() }
  t.end()
})

test('RepairTarget.onInstalled rejects mismatched moduleHash or checkpointDigest', t => {
  const f = engines()
  try {
    f.input('a', engine => engine.voteSelf())
    f.flush()
    f.submit('a', [1])
    f.until(() => [...f.nodes.values()].every(node => node.engine.appliedSeq === 2n))
    const targetNode = f.restart('c')
    const run = f.nodes.get('a').engine.run
    const target = targetNode.engine.repairTarget
    target.start('a', { run })
    target.active.phase = 'install'
    target.active.cid = 42n
    target.active.seq = 3n
    target.active.checkpointDigest = Buffer.alloc(16, 1)
    t.throws(
      () => target.onInstalled({
        cid: 42n, run, seq: 3n,
        moduleHash: Buffer.alloc(16, 9),
        ramHash: Buffer.alloc(16, 2),
      }),
      err => err.code === Err.MONSTER_ILLEGAL,
      'rejects mismatched moduleHash',
    )
    t.throws(
      () => target.onInstalled({
        cid: 42n, run, seq: 3n,
        moduleHash: targetNode.engine.wasmId.moduleHash,
        ramHash: Buffer.alloc(16, 2),
      }),
      err => err.code === Err.MONSTER_ILLEGAL,
      'rejects mismatched checkpointDigest',
    )
  } finally { f.close() }
  t.end()
})

test('repairRetired caps at 128 per peer (FIFO) and ramReads caps at 4 concurrent', t => {
  const f = engines()
  try {
    f.input('a', engine => engine.voteSelf())
    f.flush()
    const leader = f.nodes.get('a').engine
    const nonces = Array.from({ length: 129 }, (_, i) => (i + 1).toString(16).padStart(16, '0'))
    for (const nonce of nonces) {
      leader.repair = {
        target: 'c', repairNonce: nonce, phase: 'queued', seq: null, image: null, reports: new Map(), timer: null,
      }
      leader.endRepair(false)
    }
    const retired = leader.repairRetired.get('c')
    t.equal(retired.size, 128, 'repairRetired caps at 128 entries per peer')
    t.notOk(retired.has(nonces[0]), 'oldest repairNonce evicted FIFO')
    t.ok(retired.has(nonces[1]) && retired.has(nonces[128]), 'most recent 128 nonces remain retired')

    // Verify ramReads caps at 4 concurrent reads and accepts again after one completes.
    const activeNonce = 'f'.repeat(16)
    const run = leader.run
    leader.repair = {
      target: 'c', repairNonce: activeNonce, phase: 'copy', seq: 2n, image: null, reports: new Map(), timer: null,
    }
    const warnings = []
    leader.warn = err => warnings.push(err)
    const sendRamRead = (cid) => {
      f.queue.length = 0
      f.input('a', engine => engine.receiveControl('c', {
        type: 'repair_read', cid, seq: 2n, source: 'ram', start: 0, count: 4, repairNonce: activeNonce,
      }))
    }
    for (let i = 1; i <= 4; i++) {
      sendRamRead(BigInt(i))
      t.equal(leader.ramReads.size, i, `ramReads accepts concurrent read ${i}`)
    }
    sendRamRead(5n)
    t.equal(leader.ramReads.size, 4, '5th concurrent RAM read is rejected')
    t.equal(warnings.at(-1)?.code, Err.REPAIR_BUSY, '5th concurrent RAM read fails with REPAIR_BUSY')
    const errReply = f.queue.find(item => item.from === 'a' && item.message.type === 'err')
    t.equal(errReply?.message.code, Err.REPAIR_BUSY, 'peer receives REPAIR_BUSY error reply')
    t.equal(leader.fatalError, null, 'ramReads cap rejection does not stop donor')

    const [doneCid] = leader.ramReads.keys()
    f.input('a', engine => engine.receiveRepairRamReadResult({
      cid: doneCid, type: 'ack', run, seq: 2n, offset: 0, data: Buffer.alloc(4),
    }))
    t.equal(leader.ramReads.size, 3, 'completing one RAM read frees a slot')
    sendRamRead(6n)
    t.equal(leader.ramReads.size, 4, 'next RAM read is accepted once slot is freed')
  } finally { f.close() }
  t.end()
})
