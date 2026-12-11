import test from 'tape'
import { spawnSync } from 'node:child_process'
import { DatabaseSync } from 'node:sqlite'
import { oneShot, raftSchemas, schemas, validate } from '../src/util.js'
import { readMeta } from '../src/utils.js'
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
    run: '0000000000000001', repairRequired: false, established: true,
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
  t.end()
})
