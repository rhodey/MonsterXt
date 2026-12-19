import test from 'tape'
import { spawnSync } from 'node:child_process'
import { DatabaseSync } from 'node:sqlite'
import { oneShot, raftSchemas, schemas, validate, normalizeRaftOptions, CMD_CHK_BYTES } from '../src/util.js'
import { SQLiteLog } from '../src/log.js'
import { readMeta } from '../src/utils.js'
import * as utilm from '../src/utilm.js'
import * as utilr from '../src/repair/utilr.js'
import * as wire from '../src/wire.js'
import * as Err from '../src/error.js'

test('oneShot preserves its first resolution', async (t) => {
  const shot = oneShot()
  const { resolve, reject } = shot
  const value = { result: 'first' }
  t.notOk(shot.settled)
  t.equal(resolve(value), true, 'detached resolve chooses the outcome')
  t.ok(shot.settled, 'settlement is visible immediately')
  t.equal(resolve('later'), false)
  t.equal(reject(new Error('later rejection')), false)
  t.equal(await shot.promise, value, 'the original result is preserved')
  t.end()
})

test('oneShot preserves its first rejection', async (t) => {
  const shot = oneShot()
  const { resolve, reject } = shot
  const error = new Error('first rejection')
  const caught = shot.promise.catch((err) => err)
  t.notOk(shot.settled)
  t.equal(reject(error), true, 'detached reject chooses the outcome')
  t.ok(shot.settled, 'settlement is visible immediately')
  t.equal(reject(new Error('later rejection')), false)
  t.equal(resolve('later'), false)
  t.equal(await caught, error, 'the original error is preserved')
  t.end()
})

test('oneShot leaves unhandled rejection policy to its caller', (t) => {
  const moduleUrl = new URL('../src/util.js', import.meta.url).href
  for (const handled of [false, true]) {
    const child = spawnSync(process.execPath, [
      '--unhandled-rejections=strict', '--input-type=module', '--eval', `
        import { oneShot } from ${JSON.stringify(moduleUrl)}
        const shot = oneShot()
        ${handled ? 'shot.promise.catch(() => {})' : ''}
        shot.reject(new Error('unhandled oneShot rejection'))
      `,
    ], { encoding: 'utf8' })
    t.error(child.error)
    t.equal(child.status, handled ? 0 : 1,
      handled ? 'an explicit handler suppresses runtime failure' : 'an ignored rejection remains unhandled')
    if (!handled) { t.match(child.stderr, /Error: unhandled oneShot rejection/) }
  }
  t.end()
})

test('append schema enforces data/replCancelled exclusivity, tickCount caps at i64 max, and readMeta rejects missing table', (t) => {
  const base = {
    type: 'append', cid: 1n, term: 1n, seqP: -1n, termP: -1n, commitSeq: -1n,
    run: '0000000000000001', repairRequired: false, runActive: true,
  }
  t.doesNotThrow(() => validate(raftSchemas.append, { ...base, replCancelled: false }, 'append'))
  t.doesNotThrow(() => validate(raftSchemas.append, { ...base, data: [{ term: 1n, entry: Buffer.alloc(0) }] }, 'append'))
  t.throws(() => validate(raftSchemas.append, { ...base }, 'append'),
    (err) => err.code === Err.RPC_ILLEGAL)
  t.throws(() => validate(raftSchemas.append, {
    ...base, replCancelled: false, data: [{ term: 1n, entry: Buffer.alloc(0) }],
  }, 'append'), (err) => err.code === Err.RPC_ILLEGAL)

  t.equal(validate(schemas.tickCount, 9_223_372_036_854_775_807n, 'tickCount'), 9_223_372_036_854_775_807n)
  t.throws(() => validate(schemas.tickCount, 9_223_372_036_854_775_808n, 'tickCount'),
    (err) => err.code === Err.RPC_ILLEGAL)

  const db = new DatabaseSync(':memory:', { readBigInts: true })
  try {
    t.throws(() => readMeta(db), (err) => err.code === Err.MONSTER_CORRUPT)
  } finally {
    db.close()
  }

  // validateEvent rejects prototype keys and invalid sync decisions.
  const nodes = ['a', 'b', 'c']
  const status = {
    state: 'leader', leader: 'a', term: 1n, seq: 2n,
    commitSeq: 2n, followers: ['b', 'c'], run: '0000000000000001',
  }
  t.throws(() => utilm.validateEvent({ type: 'toString', status }, nodes, 'a'),
    (err) => err.code === Err.RPC_ILLEGAL)
  t.throws(() => utilm.validateEvent({
    type: 'sync', status, cmdSeq: 1n, syncSeq: 2n, quorum: true,
    agree: ['a', 'b'], disagree: ['b'], values: [Buffer.alloc(0)],
  }, nodes, 'a'), (err) => err.code === Err.RPC_ILLEGAL)
  t.throws(() => utilm.validateEvent({
    type: 'sync', status, cmdSeq: 1n, syncSeq: 2n, quorum: false,
    agree: ['a'], disagree: ['b', 'c'], values: null,
  }, nodes, 'a'), (err) => err.code === Err.RPC_ILLEGAL)

  // validateRepairInstallResult handles plain Uint8Array digests and normalizeRepairOptions caps repairPages.
  const digest = new Uint8Array(CMD_CHK_BYTES).fill(7)
  const req = { run: '0000000000000001', seq: 1n, digest: Buffer.from(digest) }
  t.doesNotThrow(() => utilr.validateRepairInstallResult({ run: req.run, seq: 1n, digest }, req))
  t.throws(() => utilr.validateRepairInstallResult({
    run: req.run, seq: 1n, digest: new Uint8Array(CMD_CHK_BYTES).fill(8),
  }, req), (err) => err.code === Err.MONSTER_ILLEGAL)
  t.throws(() => utilr.normalizeRepairOptions({ repairPages: 0xffff_ffff }),
    (err) => err.code === Err.ARGUMENT_ILLEGAL)
  t.same(utilr.normalizeRepairOptions(), { repairPages: 256, repairTimeout: 10_000 })
  t.same(utilm.normalizeKeepOptions(), { target: 1_000n, trigger: 1_500n })

  // append rejects MAX_INT seqP and undefined options fall back to defaults.
  const max = 9_223_372_036_854_775_807n
  t.throws(() => validate(raftSchemas.append, { ...base, seqP: max, replCancelled: false }, 'append'),
    (err) => err.code === Err.RPC_ILLEGAL)
  t.throws(() => validate(raftSchemas.append, {
    ...base, seqP: max - 1n, data: [{ term: 1n, entry: Buffer.alloc(0) }, { term: 1n, entry: Buffer.alloc(0) }],
  }, 'append'), (err) => err.code === Err.RPC_ILLEGAL)
  t.doesNotThrow(() => validate(raftSchemas.append, { ...base, seqP: max - 1n, replCancelled: false }, 'append'))

  const opts = normalizeRaftOptions({
    electionTimeout: undefined, appendTimeout: undefined, rpcMax: undefined, rpcMaxBytes: undefined,
  })
  t.equal(opts.electionTimeout, 100)
  t.equal(opts.appendTimeout, 300)
  t.ok(opts.rpcMax > 0)
  t.ok(opts.rpcMaxBytes > 0)
  t.throws(() => normalizeRaftOptions({ electionTimeout: null }), (err) => err.code === Err.ARGUMENT_ILLEGAL)

  const log = new SQLiteLog({ iterStepSize: undefined })
  t.equal(log.iterStepSize, 1024)
  t.throws(() => new SQLiteLog({ iterStepSize: null }), (err) => err.code === Err.ARGUMENT_ILLEGAL)

  // parseProcRequest independently verifies apply_result frames and rejects bit flips with FRAME_CORRUPT.
  const cid = 1n
  const goodFrame = wire.encodeFrame({ type: 'ack', cid, tickCount: 1n })
  const parsed = utilm.parseProcRequest({
    type: 'apply_result', cid, tickCount: 2n, timems: 10, frame: goodFrame,
  }, 'a', nodes)
  t.equal(parsed.applyReply.type, 'ack')
  const corruptFrame = Buffer.from(goodFrame)
  corruptFrame[corruptFrame.length - 1] ^= 0xff
  t.throws(() => utilm.parseProcRequest({
    type: 'apply_result', cid, tickCount: 2n, timems: 10, frame: corruptFrame,
  }, 'a', nodes), (err) => err.code === Err.FRAME_CORRUPT)
  t.end()
})
