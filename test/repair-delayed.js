import test from 'tape'
import { cluster, until, pause } from './helper.js'
import { decodeFrame } from '../src/wire.js'

test('a delayed repair instruction repeats confirmation without reinstalling an active member', async t => {
  let target
  let delayed
  let installs = 0
  let confirmations = 0
  const c = cluster({
    opts: { repairTimeout: 500 },
    transport({ from, to, message, frame }) {
      if (from === target && message.type === 'repair_installed') { confirmations++ }
      if (to === target && message.type === 'append' && message.repairRequired &&
          message.toNonce === c.nodes.get(target).gate.memberNonce) {
        delayed ??= Buffer.from(frame)
      }
    },
    local({ id, from, to, frame }) {
      if (id === target && from === 'gate' && to === 'procA' &&
          decodeFrame(frame).type === 'repair_install') { installs++ }
    },
  })
  try {
    await c.open()
    await until(() => c.nodes.get(c.leader().id).procA.engine.admitted.size === 3,
      'initial members admitted')
    const leader = c.leader()
    await leader.append(Buffer.from([2]))
    await c.settled()
    target = c.ids.find(id => id !== leader.id)
    const replacement = await c.restart(target)
    await until(() => delayed && replacement.procA.engine.run === leader.run &&
      !replacement.procA.engine.repairNeeded, 'repair completed')
    const checkpoint = replacement.procA.engine.appliedSeq
    const before = confirmations
    replacement.gate.onReceive(delayed)
    await until(() => confirmations > before, 'repeated installation confirmation')
    t.notOk(replacement.procA.engine.repairNeeded)
    t.equal(replacement.procA.engine.repairTarget.active, null)
    t.equal(replacement.procA.engine.appliedSeq, checkpoint)
    t.equal(installs, 1)
    t.equal((await leader.append(Buffer.from([3])))[2].readUInt32LE(), 5)
    await c.settled()
    await pause(550)
    t.ok(replacement.gate.isOpen, 'old instruction does not create another repair deadline')
    t.equal(installs, 1)
    t.deepEqual(replacement.apply.guest.snapshot(), c.nodes.get(leader.id).apply.guest.snapshot())
    t.equal(c.errors.length, 0)
  } finally { await c.close() }
  t.end()
})
