import test from 'tape'
import { engines } from './fixtures/engine.js'
import * as Err from '../src/error.js'

const five = ['a', 'b', 'c', 'd', 'e']
const inventory = ({ message }) =>
  message.type === 'ack' && message.ready === true && message.db1Pages !== undefined
const reports = (f, id) => f.history.filter(item =>
  item.from === id && item.message.type === 'repair_report')

function running(ids = ['a', 'b', 'c']) {
  const f = engines({}, ids)
  f.until(() => f.leader()?.engine.admitted.size === ids.length)
  const leader = f.leader()
  f.submit(leader.proc.id, [3])
  f.until(() => [...f.nodes.values()].every(node => node.engine.appliedSeq === 2n))
  const [target, reporter] = ids.filter(id => id !== leader.proc.id)
  return { f, leader, target, reporter }
}

function advance(f, count = 30) {
  for (let i = 0; i < count; i++) { f.tick() }
}

test('a competing repair receives REPAIR_BUSY without replacing the active attempt', t => {
  const { f, leader, target, reporter } = running(five)
  try {
    f.drop = inventory
    f.restart(target)
    f.until(() => leader.engine.repair?.phase === 'copy')
    const repair = leader.engine.repair
    const deadline = leader.proc.executor.timers.get(repair.timer).due
    f.restart(reporter)
    f.until(() => f.history.some(({ from, to, message }) =>
      from === leader.proc.id && to === reporter &&
      message.type === 'err' && message.code === Err.REPAIR_BUSY))
    t.equal(leader.engine.repair, repair, 'the first attempt remains active')
    t.equal(repair.target, target, 'the competing target does not replace it')
    t.equal(leader.proc.executor.timers.get(repair.timer).due, deadline,
      'rejecting the competitor preserves the original deadline')

    let cid
    f.input(target, engine => {
      cid = engine.request(leader.proc.id, { type: 'repair_request', repairNonce: repair.repairNonce }, engine.rpcTimeout, () => {})
    })
    f.flush()
    const duplicate = f.history.find(({ from, to, message }) =>
      from === leader.proc.id && to === target && message.cid === cid)
    t.equal(duplicate?.message.type, 'ack', 'the original target can repeat its request')
    t.equal(duplicate?.message.seq, repair.seq, 'the duplicate returns the same checkpoint')
    t.equal(leader.engine.repair, repair, 'the duplicate reuses the original attempt')
    t.equal(leader.proc.executor.timers.get(repair.timer).due, deadline,
      'the duplicate does not renew the deadline')
    t.notOk(leader.engine.fatalError, 'a busy donor stays healthy')
  } finally { f.close() }
  t.end()
})

test('a lost repair report is retried and supplies the missing quorum agreement', t => {
  const { f, leader, target, reporter } = running()
  let dropped = false
  try {
    f.drop = item => {
      if (item.from === reporter && item.message.type === 'repair_report' && !dropped) {
        dropped = true
        return true
      }
      return inventory(item)
    }
    f.restart(target)
    f.until(() => dropped)
    t.equal(leader.engine.repair.phase, 'vote', 'the donor waits for the missing healthy member')
    t.notOk(leader.engine.repair.reports.has(reporter))
    f.until(() => leader.engine.repair?.phase === 'copy')
    t.equal(reports(f, reporter).length, 2, 'follower resends its report after the RPC timeout')
    t.notEqual(reports(f, reporter)[0].message.cid, reports(f, reporter)[1].message.cid,
      'the retry has a fresh RPC identity')
    t.equal(leader.engine.repair.reports.size, 2, 'donor and one healthy follower form quorum')
    advance(f)
    t.equal(reports(f, reporter).length, 2, 'an acknowledged report is no longer retried')
    t.notOk(leader.engine.fatalError)
  } finally { f.close() }
  t.end()
})

test('a lost report ACK retries without replacing or counting the first report twice', t => {
  const { f, leader, target, reporter } = running()
  const cids = new Set()
  let original
  let acknowledgements = 0
  try {
    f.drop = item => {
      if (item.from === reporter && item.message.type === 'repair_report') {
        cids.add(item.message.cid)
        original ??= Buffer.from(item.message.checkpointDigest)
        if (cids.size > 1) { item.message.checkpointDigest = Buffer.alloc(original.length, 9) }
      }
      if (item.to === reporter && item.message.type === 'ack' && cids.has(item.message.cid)) {
        acknowledgements++
        if (acknowledgements === 1) { return true }
      }
      return inventory(item)
    }
    f.restart(target)
    f.until(() => acknowledgements === 2)
    t.equal(cids.size, 2, 'loss of the first ACK caused one retry')
    t.equal(leader.engine.repair.reports.size, 2, 'duplicate is still one member vote')
    t.deepEqual(leader.engine.repair.reports.get(reporter), original,
      'a duplicate cannot replace the accepted report')
    advance(f)
    t.equal(reports(f, reporter).length, 2, 'the retry ACK stops later retries')
    t.equal(acknowledgements, 2)
    t.notOk(leader.engine.fatalError)
  } finally { f.close() }
  t.end()
})

test('a report rejected after its repair session has completed stops retrying', t => {
  const { f, leader, target, reporter } = running(five)
  let dropped = false
  try {
    f.drop = item => {
      if (item.from === reporter && item.message.type === 'repair_report' && !dropped) {
        dropped = true
        return true
      }
      return false
    }
    const replacement = f.restart(target)
    f.until(() => replacement.engine.appliedSeq === 3n && !replacement.engine.repairNeeded)
    t.ok(dropped)
    t.equal(leader.engine.repair, null, 'the other healthy followers completed the repair')
    f.until(() => f.diagnostics.some(({ id, type, error }) =>
      id === reporter && type === 'warn' && error.code === Err.REPAIR_FAILED))
    t.equal(reports(f, reporter).length, 2, 'late retry reaches the closed session')
    advance(f)
    t.equal(reports(f, reporter).length, 2, 'definitive rejection ends report retries')
    t.notOk(f.nodes.get(reporter).engine.fatalError, 'rejection is a warning for the healthy follower')
    f.submit(leader.proc.id, [2])
    f.until(() => [...f.nodes.values()].every(node => node.memory.readUInt32LE() === 5))
    t.equal(f.nodes.get(reporter).calls.length, 2, 'ordinary execution continues')
  } finally { f.close() }
  t.end()
})

test('applying the next command cancels an unacknowledged checkpoint report', t => {
  const { f, leader, target, reporter } = running(five)
  try {
    f.drop = item => item.from === reporter && item.message.type === 'repair_report'
    const replacement = f.restart(target)
    f.until(() => replacement.engine.appliedSeq === 3n && !replacement.engine.repairNeeded)
    t.equal(reports(f, reporter).length, 1)
    f.submit(leader.proc.id, [2])
    f.until(() => [...f.nodes.values()].every(node => node.engine.appliedSeq === 5n))
    advance(f)
    t.equal(reports(f, reporter).length, 1, 'the old RPC timeout cannot resend after the next CMD')
    t.equal(f.nodes.get(reporter).engine.repairReport, null)
    t.notOk(f.nodes.get(reporter).engine.fatalError)
  } finally { f.close() }
  t.end()
})

test('a newer repair marker replaces the pending report from the previous marker', t => {
  const { f, leader, target, reporter } = running(five)
  let firstSeq
  try {
    f.drop = item => {
      if (item.from !== reporter || item.message.type !== 'repair_report') { return false }
      firstSeq ??= item.message.seq
      return item.message.seq === firstSeq
    }
    const first = f.restart(target)
    f.until(() => first.engine.appliedSeq === 3n && !first.engine.repairNeeded)
    t.equal(reports(f, reporter).length, 1)
    const second = f.restart(target)
    f.until(() => second.engine.appliedSeq === 4n && !second.engine.repairNeeded)
    advance(f)
    t.deepEqual(reports(f, reporter).map(item => item.message.seq), [3n, 4n],
      'only the replacement marker is reported after the first report is superseded')
    t.equal(leader.engine.repair, null)
    t.notOk(f.nodes.get(reporter).engine.fatalError)
  } finally { f.close() }
  t.end()
})
