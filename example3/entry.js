import assert from 'node:assert/strict'
import { fileURLToPath } from 'node:url'
import { Gate, Supervisor, TcpCluster, UdxRouter } from '../src/index.js'

const nodeIds = ['1', '2', '3']
const roles = ['procA', 'procB', 'apply']
const readings = { 1: 10n, 2: 20n, 3: 30n }
const id = process.argv[2]
if (!nodeIds.includes(id)) { throw new Error('usage: node example3/entry.js 1|2|3') }
const exitWithError = (err) => {
  console.error(`${id}/entry`, err.message, err)
  process.exit(1)
}

const wasmPath = fileURLToPath(new URL('../target/example3.wasm', import.meta.url))
const basePort = Number(process.env.MONSTERXT_PORT ?? 42000)
const peers = Object.fromEntries(nodeIds.map((nodeId, index) => [nodeId, {
  host: '127.0.0.1', port: basePort + index,
}]))

function decodeOutput(buf) {
  assert.equal(buf.length, 25)
  return {
    status: buf[0],
    count: buf.readBigUInt64LE(1),
    sum: buf.readBigUInt64LE(9),
    timestamp: buf.readBigUInt64LE(17),
  }
}

async function collectSamples(leader, expected) {
  const deadline = Date.now() + 5000
  const collected = []
  while (collected.length < expected) {
    const batch = leader.samples()
    if (batch) {
      collected.push(...batch[1])
    }
    if (collected.length >= expected) break
    if (Date.now() >= deadline) {
      throw new Error(`timed out waiting for ${expected} samples (got ${collected.length})`)
    }
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
  return collected
}

const supervisor = new Supervisor(async () => {
  const cluster = new TcpCluster(id, peers)
  const local = new UdxRouter(roles)
  const send = (to, frame) => cluster.send(to, frame)
  const localSend = (to, frame) => local.send(to, frame)
  const gate = new Gate(id, nodeIds, send, localSend)

  cluster.on('message', (frame) => gate.onReceive(frame))
  local.on('message', (from, frame) => gate.onReceive(frame, from))
  cluster.on('error', (err) => console.error(`${id}/tcp`, err))
  local.on('error', (err) => console.error(`${id}/udx`, err))
  gate.on('error', (err) => console.error(`${id}/gate`, err))

  const stop = () => { cluster.stop(); local.stop() }
  const cleanup = async () => {
    const results = await Promise.allSettled([cluster.close(), local.close()])
    const failure = results.find((result) => result.status === 'rejected')
    if (failure) { throw failure.reason }
  }

  try {
    await Promise.all([cluster.open(), local.open()])
    const children = Object.fromEntries(roles.map((role) => [role, {
      file: new URL(`${role}.js`, import.meta.url),
      args: [id, local.paths[role], wasmPath],
    }]))

    return {
      gate, children,
      ready: () => local.ready(),
      failed: Promise.race([cluster.failed, local.failed]),
      stop, cleanup,
    }
  } catch (err) {
    gate.stop()
    stop()
    await cleanup().catch(exitWithError)
    throw err
  }
})
supervisor.on('error', (err) => {
  if (supervisor.isStopped) { exitWithError(err) }
  console.error(`${id}/supervisor`, err)
})

let stopping = false
let closeWork
const stopped = Promise.withResolvers()
const close = () => {
  if (closeWork) { return closeWork }
  stopping = true
  closeWork = supervisor.close(true).finally(() => stopped.resolve())
  return closeWork
}
for (const signal of ['SIGINT', 'SIGTERM']) {
  process.once(signal, () => close().catch(exitWithError))
}

try {
  await supervisor.open()
  const gate = supervisor.gate
  await gate.awaitLeader()
  await gate.awaitEvent('clock')

  const finalSync = gate.awaitEvent('sync', (event) => event.cmdSeq >= 3n)
  finalSync.catch(() => {})

  // Each node submits a reading via sample(); Procs stamp and XXH3-frame it.
  const data = Buffer.alloc(8)
  data.writeBigUInt64LE(readings[id])
  gate.sample(data)

  if (gate.state === 'leader') {
    const entries = await collectSamples(gate, nodeIds.length)
    const frames = entries.map(([, , , frame]) => frame)

    // Leader passes raw XXH3-framed samples straight into WASM step() for verification.
    const [run, seq, values] = await gate.appendBatch(frames)
    let last
    for (let i = 0; i < values.length; i++) {
      const out = decodeOutput(values[i])
      assert.equal(out.status, 0)
      console.log(
        `OK ${run}/${seq}[${i}] from=${entries[i][0]} ts=${out.timestamp} count=${out.count} sum=${out.sum}`,
      )
      last = out
    }
    assert.equal(last.count, 3n)
    assert.equal(last.sum, 60n)

    // Tampering with 1 bit in a raw frame is rejected by WASM step() without mutating state.
    const tampered = Buffer.from(frames[0])
    tampered[tampered.length - 1] ^= 0x01
    const [badRun, badSeq, badBuf] = await gate.append(tampered)
    const bad = decodeOutput(badBuf)
    assert.equal(bad.status, 1)
    assert.equal(bad.count, 3n)
    assert.equal(bad.sum, 60n)
    console.log(`REJECTED ${badRun}/${badSeq} status=${bad.status} count=${bad.count} sum=${bad.sum}`)

    // Allow the final SYNC to reach followers before exiting.
    await new Promise((resolve) => setTimeout(resolve, 200))
  } else if (gate.commitSeq < 4n) {
    await Promise.race([finalSync, stopped.promise])
  }
} catch (err) {
  if (!stopping) { console.error(err); process.exitCode = 1 }
} finally {
  await close().catch(exitWithError)
}
