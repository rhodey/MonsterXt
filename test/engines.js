import test from 'tape'
import { engines } from './fixtures/engine.js'
import * as Err from '../src/error.js'

test('Ft-derived engines elect, establish readiness, and agree on a batch', (t) => {
  const f = engines()
  try {
    f.until(() => f.leader()?.engine.admitted.size === 3)
    const leader = f.leader()
    f.submit(leader.proc.id, [1, 2, 3])
    f.until(() => [...f.nodes.values()].every((node) => node.engine.appliedSeq === 2n))
    for (const node of f.nodes.values()) {
      t.equal(node.memory.readUInt32LE(), 6, 'same final RAM')
      t.equal(node.calls.length, 3, 'each item executed once')
      t.equal(node.engine.pendingCommand, null, 'SYNC cleared pending command')
    }
    const result = leader.results.find((message) => message.clientId && message.type === 'ack')
    t.deepEqual(
      result.results.map(([status, value]) => [status, value.readUInt32LE()]),
      [
        [0, 1],
        [0, 3],
        [0, 6]
      ],
      'ordered results'
    )
    t.equal(result.run, leader.engine.run, 'result identifies run')
  } finally {
    f.close()
  }
  t.end()
})

test('a restarted follower installs donor DB1 and RAM then catches up', (t) => {
  const f = engines()
  try {
    f.until(() => f.leader()?.engine.admitted.size === 3)
    const leader = f.leader()
    f.submit(leader.proc.id, [7])
    f.until(() => [...f.nodes.values()].every((node) => node.engine.appliedSeq === 2n))
    const id = [...f.nodes.keys()].find((id) => id !== leader.proc.id)
    const target = f.restart(id)
    f.until(() => target.engine.appliedSeq >= 3n && !target.engine.repairNeeded)
    t.equal(target.memory.readUInt32LE(), 7, 'RAM restored')
    t.equal(target.calls.length, 0, 'old application command was not replayed')
    f.submit(leader.proc.id, [4])
    f.until(() => [...f.nodes.values()].every((node) => node.memory.readUInt32LE() === 11))
    t.equal(target.calls.length, 1, 'new command executes after installation')
    t.equal(leader.engine.repair, null, 'installation confirmation released donor')
  } finally {
    f.close()
  }
  t.end()
})

test('data replication ACK loss delays execution and retry executes each item once', (t) => {
  const f = engines()
  try {
    f.until(() => f.leader()?.engine.admitted.size === 3)
    const leader = f.leader()
    const held = []
    f.drop = (item) => {
      if (
        item.message.type === 'ack' &&
        f.history.some(
          (sent) =>
            sent.message.cid === item.message.cid && sent.message.type === 'append' && sent.message.data
        )
      ) {
        held.push(item)
        return true
      }
      return false
    }
    f.submit(leader.proc.id, [2, 5])
    t.ok(
      [...f.nodes.values()].every((node) => node.calls.length === 0),
      'no Apply before quorum commit'
    )
    f.drop = () => false
    f.input(leader.proc.id, (engine) => engine.receive(held[0].from, held[0].message))
    f.flush()
    f.until(() => [...f.nodes.values()].every((node) => node.calls.length === 2))
    t.ok(
      [...f.nodes.values()].every((node) => node.memory.readUInt32LE() === 7),
      'retry commits the original batch'
    )
    const replication = f.history.find((item) => item.from === leader.proc.id && item.message.data)
    f.input(replication.to, (engine) => engine.receive(replication.from, replication.message))
    f.flush()
    t.ok(
      [...f.nodes.values()].every((node) => node.calls.length === 2),
      'duplicate replication does not execute again'
    )
  } finally {
    f.close()
  }
  t.end()
})

test('old startup traffic is ignored before it can initialize a restarted follower', (t) => {
  const f = engines()
  try {
    f.until(() => f.leader()?.engine.admitted.size === 3)
    const leader = f.leader()
    const peer = [...f.nodes.keys()].find((id) => id !== leader.proc.id)
    const old = f.history.find(
      (item) => item.to === peer && item.message.type === 'append' && item.message.toNonce === peer.repeat(32)
    )
    const fresh = f.restart(peer)
    f.input(peer, (engine) => engine.receive(old.from, old.message))
    t.equal(fresh.engine.run, null, 'old destination nonce cannot establish a run')
    t.equal(fresh.engine.log.seq, -1n, 'old traffic cannot install genesis')
  } finally {
    f.close()
  }
  t.end()
})

test('a leader outside the command quorum takes the fatal path', (t) => {
  const f = engines()
  try {
    f.until(() => f.leader()?.engine.admitted.size === 3)
    const leader = f.leader()
    leader.memory.writeUInt32LE(100)
    f.submit(leader.proc.id, [1])
    t.equal(leader.engine.fatalError?.code, Err.REPAIR_NO_QUORUM,
      'leader rejects proven disagreement without calling it a timeout')
    t.notOk(
      leader.results.some((message) => message.clientId && message.type === 'ack'),
      'no successful caller result'
    )
  } finally {
    f.close()
  }
  t.end()
})

test('lost installed ACK retries without repeating installation or retaining donor copies', (t) => {
  const f = engines()
  try {
    f.until(() => f.leader()?.engine.admitted.size === 3)
    const leader = f.leader()
    f.submit(leader.proc.id, [9])
    f.until(() => [...f.nodes.values()].every((node) => node.engine.appliedSeq === 2n))
    let dropped = false
    f.drop = (item) => {
      if (
        !dropped &&
        item.message.type === 'ack' &&
        f.history.some(
          (sent) => sent.message.type === 'repair_installed' && sent.message.cid === item.message.cid
        )
      ) {
        dropped = true
        return true
      }
      return false
    }
    const target = f.restart([...f.nodes.keys()].find((id) => id !== leader.proc.id))
    f.until(() => target.engine.appliedSeq === 3n && !target.engine.repairNeeded)
    t.ok(dropped, 'first installation ACK was lost')
    t.equal(
      target.results.filter((message) => message.type === 'repair_install').length,
      1,
      'installation ran once'
    )
    t.equal(leader.proc._repair1.active, null, 'DB1 donation snapshot released')
    t.equal(leader.pins.size, 0, 'RAM donation snapshot released')
  } finally {
    f.close()
  }
  t.end()
})

test('disagreeing repair vote makes quorum impossible in three nodes', (t) => {
  const f = engines()
  try {
    f.until(() => f.leader()?.engine.admitted.size === 3)
    const leader = f.leader()
    f.submit(leader.proc.id, [3])
    f.until(() => [...f.nodes.values()].every((node) => node.engine.appliedSeq === 2n))
    const peers = [...f.nodes.keys()].filter((id) => id !== leader.proc.id)
    f.nodes.get(peers[0]).engine.ramHash = Buffer.alloc(16, 9)
    const target = f.restart(peers[1])
    f.until(() => leader.engine.fatalError)
    t.equal(leader.engine.fatalError?.code, Err.REPAIR_NO_QUORUM,
      'donor rejects proven disagreement without calling it a timeout')
    t.equal(
      target.results.filter((message) => message.type === 'repair_install').length,
      0,
      'unconfirmed image is never installed'
    )
  } finally {
    f.close()
  }
  t.end()
})

test('an expired repair cannot be renewed by a delayed request from that startup', (t) => {
  const f = engines({ repairTimeout: 400 })
  try {
    f.until(() => f.leader()?.engine.admitted.size === 3)
    const leader = f.leader()
    f.submit(leader.proc.id, [3])
    f.until(() => [...f.nodes.values()].every((node) => node.engine.appliedSeq === 2n))
    f.drop = (item) =>
      item.message.type === 'ack' && item.message.ready === true && item.message.db1Pages !== undefined
    const target = f.restart([...f.nodes.keys()].find((id) => id !== leader.proc.id))
    f.until(() => leader.engine.repair?.phase === 'copy')
    const request = f.history.find(
      (item) => item.from === target.proc.id && item.message.type === 'repair_request'
    )
    f.until(() => leader.engine.repair === null)
    const seq = leader.engine.seq
    f.input(leader.proc.id, (engine) => engine.receive(request.from, request.message))
    f.flush()
    t.equal(leader.engine.repair, null, 'expired startup stays retired')
    t.equal(leader.engine.seq, seq, 'delayed request cannot append another marker')
  } finally {
    f.close()
  }
  t.end()
})

test('a lagging follower applies repair marker and following CMD from the same committed suffix', (t) => {
  const f = engines({}, ['a', 'b', 'c', 'd', 'e'])
  try {
    f.until(() => f.leader()?.engine.admitted.size === 5)
    const leader = f.leader()
    f.submit(leader.proc.id, [2])
    f.until(() => [...f.nodes.values()].every((node) => node.engine.appliedSeq === 2n))
    const peers = [...f.nodes.keys()].filter((id) => id !== leader.proc.id)
    const lagging = f.nodes.get(peers[0])
    f.drop = (item) => item.to === peers[0] && item.message.type === 'append' && item.message.data
    const target = f.restart(peers[1])
    f.until(() => target.engine.appliedSeq === 3n && !target.engine.repairNeeded)
    f.submit(leader.proc.id, [4])
    f.until(() => leader.engine.appliedSeq === 5n)
    t.equal(lagging.engine.appliedSeq, 2n, 'follower held before repair marker')
    // Keep dropping the original short request's resends until a new request reads the full suffix.
    f.drop = item => item.to === peers[0] && item.message.type === 'append' && item.message.data?.length < 3
    f.until(() => lagging.engine.appliedSeq === 5n)
    t.equal(lagging.memory.readUInt32LE(), 6, 'follower continues to CMD after marker')
    t.ok(
      f.history.some((item) => item.to === peers[0] && item.message.data?.length === 3),
      'marker, CMD, and SYNC arrived in one suffix'
    )
    t.equal(lagging.engine.repairReport, null, 'next CMD releases old checkpoint vote')
  } finally {
    f.close()
  }
  t.end()
})

test('a majority discovers each other and elects with the last member offline', (t) => {
  const f = engines()
  try {
    f.drop = (item) => item.from === 'c' || item.to === 'c'
    f.until(() => f.leader()?.engine.admitted.size === 2)
    const leader = f.leader()
    t.ok(['a', 'b'].includes(leader.proc.id), 'reachable majority elected its leader')
    f.submit(leader.proc.id, [5])
    f.until(() => ['a', 'b'].every((id) => f.nodes.get(id).engine.appliedSeq === 2n))
    t.equal(f.nodes.get('a').memory.readUInt32LE(), 5, 'first healthy member applied')
    t.equal(f.nodes.get('b').memory.readUInt32LE(), 5, 'second healthy member applied')
  } finally {
    f.close()
  }
  t.end()
})

test('an old repair request cannot displace a member after two successful repairs', (t) => {
  const f = engines()
  try {
    f.until(() => f.leader()?.engine.admitted.size === 3)
    const leader = f.leader()
    f.submit(leader.proc.id, [1])
    f.until(() => [...f.nodes.values()].every((node) => node.engine.appliedSeq === 2n))
    const id = [...f.nodes.keys()].find((id) => id !== leader.proc.id)
    const first = f.restart(id)
    f.until(() => first.engine.appliedSeq === 3n && !first.engine.repairNeeded)
    const old = f.history.find((item) => item.from === id && item.message.type === 'repair_request')
    const current = f.restart(id)
    f.until(() => current.engine.appliedSeq === 4n && !current.engine.repairNeeded)
    const seq = leader.engine.seq
    f.input(leader.proc.id, (engine) => engine.receive(id, old.message))
    f.flush()
    for (let count = 0; count < 30; count++) f.tick()
    t.equal(leader.engine.seq, seq, 'old request did not append another marker')
    t.equal(leader.engine.peerNonces.get(id), current.engine.memberNonce, 'current member nonce retained')
    t.notOk(current.engine.repairNeeded, 'installed member remains live')
    t.notOk(current.engine.fatalError, 'stale repair request did not force restart')
    f.submit(leader.proc.id, [2])
    f.until(() => [...f.nodes.values()].every((node) => node.memory.readUInt32LE() === 3))
    t.equal(current.calls.length, 1, 'current member continues ordinary execution')
  } finally {
    f.close()
  }
  t.end()
})

test('an active RPC counts only the responding startup it addressed', (t) => {
  const f = engines()
  try {
    f.until(() => f.leader()?.engine.admitted.size === 3)
    const leader = f.leader()
    const peer = [...f.nodes.keys()].find((id) => id !== leader.proc.id)
    const nonce = leader.engine.peerNonces.get(peer)
    let cid
    let completed = false
    f.input(leader.proc.id, (engine) => {
      cid = engine.request(peer, { type: 'repair_status' }, 100, () => {
        completed = true
      })
    })
    const reply = {
      type: 'ack',
      from: peer,
      memberNonce: 'x'.repeat(32),
      toNonce: leader.engine.memberNonce,
      run: leader.engine.run,
      term: leader.engine.term,
      cid
    }
    f.input(leader.proc.id, (engine) => engine.receive(peer, reply))
    t.notOk(completed, 'another startup cannot complete the pending request')
    t.equal(leader.engine.peerNonces.get(peer), nonce, 'rejected reply cannot replace the known peer nonce')
    f.input(leader.proc.id, (engine) => engine.receive(peer, { ...reply, memberNonce: nonce }))
    t.ok(completed, 'the addressed startup completes its request')
  } finally {
    f.close()
  }
  t.end()
})

test('a previously unseen delayed sender startup must pass fresh discovery', (t) => {
  const f = engines()
  try {
    f.until(() => f.leader()?.engine.admitted.size === 3)
    const leader = f.leader()
    f.submit(leader.proc.id, [1])
    f.until(() => [...f.nodes.values()].every((node) => node.engine.appliedSeq === 2n))
    const id = [...f.nodes.keys()].find((id) => id !== leader.proc.id)
    let delayed
    const old = f.restart(id)
    f.drop = (item) => {
      if (item.to === id && item.message.type === 'append') return true
      if (
        item.from === id &&
        item.to === leader.proc.id &&
        item.message.type === 'vote_request' &&
        item.message.toNonce === leader.engine.memberNonce
      ) {
        delayed = item
        return true
      }
      return item.from === id && item.to !== leader.proc.id
    }
    f.until(() => delayed)
    t.notEqual(
      leader.engine.peerNonces.get(id),
      old.engine.memberNonce,
      'old startup was never admitted to receiver discovery'
    )
    f.drop = () => false
    const current = f.restart(id)
    f.until(() => current.engine.appliedSeq === 3n && !current.engine.repairNeeded)
    f.input(leader.proc.id, (engine) => engine.receive(id, delayed.message))
    f.flush()
    t.equal(
      leader.engine.peerNonces.get(id),
      current.engine.memberNonce,
      'fresh nonce challenge preserves the current live peer'
    )
    f.submit(leader.proc.id, [2])
    f.until(() => [...f.nodes.values()].every((node) => node.memory.readUInt32LE() === 3))
    t.notOk(current.engine.fatalError, 'current peer remains available after delayed old packet')
  } finally {
    f.close()
  }
  t.end()
})

test('a delayed nonce response cannot supersede a newer confirmed startup', (t) => {
  const f = engines()
  try {
    f.until(() => f.leader()?.engine.admitted.size === 3)
    const leader = f.leader()
    f.submit(leader.proc.id, [1])
    f.until(() => [...f.nodes.values()].every((node) => node.engine.appliedSeq === 2n))
    const id = [...f.nodes.keys()].find((id) => id !== leader.proc.id)
    let delayed
    f.restart(id)
    f.drop = (item) => {
      if (item.from === id && item.to === leader.proc.id && item.message.type === 'nonce') {
        delayed ??= item
        return true
      }
      return false
    }
    f.until(() => delayed)
    f.drop = () => false
    const current = f.restart(id)
    f.until(() => current.engine.appliedSeq === 3n && !current.engine.repairNeeded)
    f.input(leader.proc.id, (engine) => engine.receive(id, delayed.message))
    f.flush()
    t.equal(
      leader.engine.peerNonces.get(id),
      current.engine.memberNonce,
      'older challenge response cannot roll back confirmed identity'
    )
    t.equal(
      leader.engine.admitted.get(id),
      current.engine.memberNonce,
      'readiness remains bound to installed startup'
    )
  } finally {
    f.close()
  }
  t.end()
})


test('missing command outcomes end the run with an outcome timeout', t => {
  const f = engines()
  try {
    f.until(() => f.leader()?.engine.admitted.size === 3)
    const leader = f.leader()
    f.drop = item => item.message.type === 'monster_outcome'
    f.submit(leader.proc.id, [4])
    f.until(() => [...f.nodes.values()].every(node => node.calls.length === 1))
    t.equal(leader.engine.commitSeq, 1n, 'CMD committed and executed before agreement stalls')
    t.equal(leader.engine.reports.size, 1, 'only the leader outcome is available')
    t.ok([...f.nodes.values()].every(node => node.memory.equals(leader.memory)),
      'missing reports hide matching executions, not a known disagreement')
    const deadline = leader.proc.executor.timers.get(leader.engine.decisionTimer).due
    f.until(() => leader.engine.fatalError)
    t.equal(leader.engine.fatalError.code, Err.REPAIR_OUTCOME_TIMEOUT)
    t.equal(leader.engine.now, deadline, 'the command agreement deadline ends the run')
    t.notOk(leader.results.some(message => message.clientId && message.type === 'ack'),
      'no successful caller result without agreement')
  } finally { f.close() }
  t.end()
})

for (const deliverCancel of [true, false]) {
  test(`missing repair votes report repair timeout with target cancellation ${deliverCancel ? 'delivered' : 'lost'}`, t => {
    const f = engines({ repairTimeout: 400 })
    try {
      f.until(() => f.leader()?.engine.admitted.size === 3)
      const leader = f.leader()
      f.submit(leader.proc.id, [3])
      f.until(() => [...f.nodes.values()].every(node => node.engine.appliedSeq === 2n))
      let request
      let admit = false
      f.drop = item => {
        if (item.message.type === 'repair_request') {
          request ??= item
          return !admit
        }
        if (item.message.type === 'repair_report') return true
        return item.message.type === 'repair_cancel' && !deliverCancel
      }
      const id = [...f.nodes.keys()].find(id => id !== leader.proc.id)
      const target = f.restart(id)
      f.until(() => request)
      // Delay admission so the target deadline precedes the donor deadline.
      for (let i = 0; i < 4; i++) f.tick()
      admit = true
      f.input(leader.proc.id, engine => engine.receive(request.from, request.message))
      f.flush()
      f.until(() => leader.engine.repair?.phase === 'vote')
      const targetDeadline = target.engine.repairTarget.active.deadline
      const donorDeadline = leader.proc.executor.timers.get(leader.engine.repair.timer).due
      t.ok(targetDeadline < donorDeadline, 'target expires before the donor')
      t.equal(leader.engine.repair.reports.size, 1, 'no healthy follower report has arrived')
      f.until(() => leader.engine.fatalError)
      t.ok(f.history.some(item => item.from === id && item.message.type === 'repair_cancel'),
        'target timeout sends cancellation')
      t.equal(leader.engine.fatalError.code, Err.REPAIR_TIMEOUT)
      t.equal(target.engine.fatalError?.code, Err.REPAIR_TIMEOUT, 'target reports its total repair deadline')
      t.equal(leader.engine.now, deliverCancel ? targetDeadline : donorDeadline,
        deliverCancel ? 'target cancellation ends the stalled vote' : 'donor deadline handles the lost cancellation')
      t.equal(leader.engine.repair, null, 'the attempt is released')
      t.equal(leader.proc._repair1.active, null, 'the DB1 snapshot is released')
      t.notOk(target.results.some(message => message.type === 'repair_install'),
        'no unapproved checkpoint is installed')
    } finally { f.close() }
    t.end()
  })
}

for (const phase of ['queued', 'copy']) {
  test(`repair expiry during ${phase} warns and lets the leader continue`, t => {
    const f = engines({ repairTimeout: 400 }, ['a', 'b', 'c', 'd', 'e'])
    try {
      f.until(() => f.leader()?.engine.admitted.size === 5)
      const leader = f.leader()
      f.submit(leader.proc.id, [3])
      f.until(() => [...f.nodes.values()].every(node => node.engine.appliedSeq === 2n))
      f.drop = ({ message }) => message.type === 'repair_cancel' ||
        (message.type === 'ack' && message.ready === true && message.db1Pages !== undefined) ||
        (phase === 'queued' && message.type === 'monster_outcome')
      if (phase === 'queued') {
        f.submit(leader.proc.id, [4])
        f.until(() => [...f.nodes.values()].every(node => node.calls.length === 2))
      }
      const target = f.restart([...f.nodes.keys()].find(id => id !== leader.proc.id))
      f.until(() => leader.engine.repair?.phase === phase)
      f.until(() => f.diagnostics.some(({ id, type, error }) =>
        id === leader.proc.id && type === 'warn' && error.code === Err.REPAIR_TIMEOUT))
      t.notOk(leader.engine.fatalError, 'the donor warns without stopping the run')
      t.equal(target.engine.fatalError?.code, Err.REPAIR_TIMEOUT, 'the unfinished target restarts')
      t.equal(leader.engine.repair, null, 'the attempt is released')
      t.equal(leader.proc._repair1.active, null, 'no DB1 snapshot remains')
      t.equal(leader.pins.size, 0, 'no RAM snapshot remains')
      f.drop = () => false
      if (phase === 'queued') f.until(() => leader.engine.appliedSeq === 4n)
      f.submit(leader.proc.id, [2])
      const expected = phase === 'queued' ? 9 : 5
      f.until(() => leader.results.some(message => message.type === 'ack' &&
        message.results?.[0]?.[1]?.readUInt32LE() === expected))
      t.equal(leader.memory.readUInt32LE(), expected, 'later commands still reach agreement')
    } finally { f.close() }
    t.end()
  })
}
