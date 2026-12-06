import test from 'tape'
import { cluster, until } from './helper.js'
import * as wire from '../src/wire.js'
import { encodePeerFrame } from './fixtures/peer-frame.js'

function guest() {
  const ram = Buffer.alloc(128 * 1024)
  return {
    init() { ram.fill(0) },
    step(input) {
      const value = ram.readUInt32LE() + (input[0] ?? 0)
      ram.writeUInt32LE(value)
      return Buffer.from(ram.subarray(0, 4))
    },
    snapshot() { return Buffer.from(ram) },
    swap(image) { image.copy(ram) },
  }
}

test('repair installs a large RAM image through bounded local frames', async t => {
  let largest = 0
  const c = cluster({ createGuest: guest, opts: { repairPages: 1 },
    local({ frame }) { largest = Math.max(largest, frame.length) },
  })
  try {
    await c.open()
    const leader = c.leader()
    await leader.append(Buffer.from([3]))
    await c.settled()
    const id = c.ids.find(id => id !== leader.id)
    const target = await c.restart(id)
    await until(() => target.procA.engine.ready && !target.procA.engine.repairNeeded && target.procA.engine.appliedSeq > 0n, 'installed target')
    await leader.append(Buffer.from([4]))
    await c.settled()
    t.ok(largest < 8192, '128 KiB image never requires a full-image local frame')
    t.deepEqual(target.apply.guest.snapshot(), c.nodes.get(leader.id).apply.guest.snapshot())
    t.equal(target.apply.guest.snapshot().readUInt32LE(), 7)
  } finally { await c.close() }
  t.end()
})

test('changed RAM transfer bytes are rejected by final installed-image validation', async t => {
  let targetId = null
  let changed = false
  let installed = false
  const c = cluster({ opts: { repairPages: 1 },
    transport({ to, message }) {
      if (to === targetId && message.type === 'ack' && Buffer.isBuffer(message.data) && !changed) {
        changed = true
        const data = Buffer.from(message.data)
        data[0] ^= 1
        c.nodes.get(to).gate.onReceive(encodePeerFrame({ to, message: { ...message, data } }))
        return false
      }
    },
    local({ id, to, frame }) {
      const decoded = wire.decodeFrame(frame)
      const message = decoded.message ?? decoded
      if (id === targetId && to === 'apply' && message.type === 'repair_ram_install') { installed = true }
    },
  })
  try {
    await c.open()
    const leader = c.leader()
    await leader.append(Buffer.from([5]))
    await c.settled()
    targetId = c.ids.find(id => id !== leader.id)
    const target = await c.restart(targetId)
    await until(() => changed && !target.gate.isOpen, 'failed installed hash')
    t.ok(installed, 'transfer reaches final installation before hash rejection')
    t.ok(c.errors.some(({ id, error }) => id === targetId && /checkpoint digest/.test(error.message)))
    t.ok(leader.isOpen, 'leader keeps its healthy run while target fails')
  } finally { await c.close() }
  t.end()
})
