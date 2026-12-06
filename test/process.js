import test from 'tape'
import net from 'node:net'
import { execFileSync } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { Gate, Supervisor, TcpCluster, UdxRouter } from '../src/index.js'
import { decodePeerFrame } from './fixtures/peer-frame.js'
import { until } from './helper.js'

const ids = ['a', 'b', 'c']
const roles = ['procA', 'procB', 'apply']
const worker = new URL('./fixtures/process-worker.js', import.meta.url)
const encode = value => {
  const bytes = Buffer.alloc(8)
  bytes.writeBigUInt64LE(BigInt(value))
  return bytes
}

async function addresses() {
  const servers = ids.map(() => net.createServer())
  try {
    await Promise.all(servers.map(server => new Promise((resolve, reject) => {
      server.once('error', reject)
      server.listen(0, '127.0.0.1', resolve)
    })))
    return Object.fromEntries(ids.map((id, index) => [id, {
      host: '127.0.0.1', port: servers[index].address().port,
    }]))
  } finally {
    await Promise.all(servers.map(server => new Promise(resolve => server.close(resolve))))
  }
}

test('TCP and Unix workers execute real WASM batches, repair a restart, and start a new run after election', async t => {
  const directory = mkdtempSync(join(tmpdir(), 'monsterxt-process-'))
  const wasm = join(directory, 'step.wasm')
  const supervisors = new Map()
  const runs = new Map()
  const messages = []
  const errors = []
  const cleaned = []
  try {
    execFileSync(fileURLToPath(new URL('../wasm/build.sh', import.meta.url)), [wasm])
    const peers = await addresses()
    for (const id of ids) {
      const supervisor = new Supervisor(async () => {
        const cluster = new TcpCluster(id, peers, { reconnectDelay: 10, connectTimeout: 100, bindHost: '127.0.0.1' })
        const local = new UdxRouter(roles)
        const gate = new Gate(id, ids, (to, frame) => {
          messages.push({ from: id, to, message: decodePeerFrame(frame).message })
          cluster.send(to, frame)
        }, (to, frame) => local.send(to, frame), { tickInterval: 5, localTimeout: 3_000 })
        const run = { gate, cluster, local, children: null }
        runs.set(id, run)
        cluster.on('message', frame => gate.onReceive(frame))
        local.on('message', (role, frame) => gate.onReceive(frame, role))
        for (const component of [gate, cluster, local]) {
          component.on('error', error => errors.push({ id, error }))
        }
        await Promise.all([cluster.open(), local.open()])
        return {
          gate,
          children: Object.fromEntries(roles.map(role => [role, {
            file: worker, args: [id, local.paths[role], wasm],
          }])),
          ready: async children => { run.children = children; await local.ready() },
          failed: Promise.race([cluster.failed, local.failed]),
          stop: () => { cluster.stop(); local.stop() },
          cleanup: async () => {
            await Promise.all([cluster.close(), local.close()])
            cleaned.push(run)
          },
        }
      }, { restartDelay: 20, startupTimeout: 10_000 })
      supervisor.on('error', error => errors.push({ id, error }))
      supervisors.set(id, supervisor)
    }
    await Promise.all([...supervisors.values()].map(supervisor => supervisor.open()))
    const leader = await until(() => [...supervisors.values()].map(supervisor => supervisor.gate)
      .find(gate => gate?.isOpen && gate.state === 'leader'), 'TCP leader', 15_000)
    const large = (1n << 53n) + 3n
    const [firstRun, batchSeq, outcomes] = await leader.appendBatch([encode(large), encode(3)])
    t.deepEqual(outcomes, [{ status: 'fulfilled', value: encode(large) }, { status: 'fulfilled', value: encode(large + 3n) }])
    t.equal(typeof batchSeq, 'bigint')
    t.equal(firstRun, leader.run)
    await until(() => [...supervisors.values()].every(supervisor => supervisor.gate?.commitSeq >= batchSeq), 'initial batch replication')
    const followerId = ids.find(id => id !== leader.id)
    const previous = runs.get(followerId)
    const previousNonce = previous.gate.memberNonce
    previous.children.get('procA').kill('SIGKILL')
    const replacement = await until(() => {
      const gate = supervisors.get(followerId).gate
      return gate?.isOpen && gate.memberNonce !== previousNonce && gate.commitSeq >= batchSeq ? gate : null
    }, 'follower repair after process restart', 15_000)
    t.equal(replacement.run, firstRun, 'repaired follower joins the surviving run')
    t.ok(cleaned.includes(previous), 'old worker group and sockets are cleaned up')
    t.ok([...previous.children.values()].every(child => child.exitCode !== null || child.signalCode !== null))
    const installed = await until(() => messages.some(item =>
      item.from === followerId && item.message.type === 'repair_installed'), 'follower installation notification')
    t.ok(installed)
    const [nextRun, nextSeq, nextValue] = await leader.append(encode(7))
    t.deepEqual(nextValue, encode(large + 10n), 'processing continues from repaired state')
    t.equal(nextRun, firstRun)
    await until(() => replacement.commitSeq >= nextSeq, 'repaired member catches up')
    const lostLeader = runs.get(leader.id)
    lostLeader.children.get('procB').kill('SIGKILL')
    const elected = await until(() => [...supervisors.values()].map(supervisor => supervisor.gate)
      .find(gate => gate?.isOpen && gate.state === 'leader' && gate.run !== firstRun),
    'replacement leader and fresh run', 20_000)
    const [freshRun, , freshValue] = await elected.append(encode(4))
    t.deepEqual(freshValue, encode(4), 'first application command observes fresh WASM RAM')
    t.notEqual(freshRun, firstRun)
    t.ok(messages.some(item => item.message.type === 'monster_outcome'), 'real peers exchange execution outcomes')
  } catch (err) {
    const recent = errors.slice(-8).map(({ id, error }) => `${id}: ${error.message}`).join('\n')
    err.message += `\nRecent node diagnostics\n${recent}`
    throw err
  } finally {
    await Promise.all([...supervisors.values()].map(supervisor => supervisor.close()))
    rmSync(directory, { recursive: true, force: true })
  }
  t.end()
})
