import { DatabaseSync } from 'node:sqlite'
import test from 'tape'
import { ErrorWithCode, ARGUMENT_ILLEGAL, LOG_CORRUPT, LOG_NOT_OPEN, RAFT_ILLEGAL, SQLITE_ERROR } from '../src/error.js'
import { logFixture, toBuf, toEntry } from './fixtures/log.js'
const MAX_SEQ = 9_223_372_036_854_775_807n

test('append batch requires a caller transaction before writing', (t) => {
  const { create } = logFixture(t, '02-batch-transaction')
  const log = create()
  log.open()
  const seed = toEntry('seed')
  log.append(seed)

  const exec = log.db.exec.bind(log.db)
  const insert = log._statements.insert.run.bind(log._statements.insert)
  let writes = 0
  log.db.exec = (...args) => { writes++; return exec(...args) }
  log._statements.insert.run = (...args) => { writes++; return insert(...args) }
  try {
    log.appendBatch([toEntry('one'), toEntry('two')])
    t.fail('batch should require a caller transaction')
  } catch (err) {
    t.ok(err instanceof ErrorWithCode, 'missing transaction uses ErrorWithCode')
    t.equal(err.code, RAFT_ILLEGAL, 'missing transaction has RAFT_ILLEGAL code')
    t.equal(err.message, '(log appendBatch) appendBatch requires a transaction',
      'missing transaction includes operation context')
    t.equal(err.sqlCode, null, 'missing transaction has no SQLite code')
  } finally {
    delete log.db.exec
    delete log._statements.insert.run
  }
  t.equal(writes, 0, 'rejection reaches neither transaction setup nor inserts')
  t.notOk(log.db.isTransaction, 'rejection leaves no transaction open')
  t.equal(log.begin, 0n, 'rejection preserves the cached beginning')
  t.equal(log.seq, 0n, 'rejection preserves the cached sequence')
  t.equal(log.head, seed.entry, 'rejection preserves the cached head')
  t.deepEqual([...log.iter()], [seed], 'rejection preserves stored history')
  t.end()
})

test('empty payloads can be appended after reading and from zero-byte views', (t) => {
  const source = logFixture(t, 'empty-view').create()
  const target = logFixture(t, 'empty-view').create()
  t.teardown(() => { source.close(); target.close() })
  source.open()
  target.open()
  source.append(toEntry(Buffer.alloc(0)))
  const readback = source.iter().next().value
  const view = toEntry(Buffer.from(new ArrayBuffer(0)))

  for (const record of [readback, view]) {
    target.append(record)
    t.equal(target.head, record.entry, 'append keeps ownership of the original empty buffer')
    target.db.exec('BEGIN IMMEDIATE')
    target.appendBatch([record])
    target.db.exec('COMMIT')
    t.equal(target.head, record.entry, 'appendBatch keeps ownership of the original empty buffer')
  }
  const rows = target.db.prepare('SELECT seq, typeof(entry) AS type, length(entry) AS size FROM raft_log').all()
  t.deepEqual(rows.map((row) => row.seq), [0n, 1n, 2n, 3n], 'both append paths preserve sequence order')
  t.ok(rows.every((row) => row.type === 'blob' && row.size === 0n),
    'all empty payloads bind as zero-length BLOBs rather than NULL')
  t.deepEqual([...target.iter()], [readback, readback, view, view],
    'readback records and external zero-byte views remain readable')
  t.end()
})

test('append and trim validate arguments', (t) => {
  const { create } = logFixture(t, '02-validation')
  const log = create()
  log.open()

  const throwsInvalidArgument = (run, message, label) => {
    try {
      run()
      t.fail(`${label} should throw`)
    } catch (err) {
      t.match(err.message, message, `${label} explains the invalid argument`)
      t.equal(err.code, RAFT_ILLEGAL, `${label} has RAFT_ILLEGAL code`)
      t.equal(err.sqlCode, null, `${label} has no SQLite code`)
    }
  }

  t.throws(() => log.append('nope'), /data must be object/, 'append requires an object')
  t.throws(() => log.append({ term: 1n, entry: 'nope' }), /entry must be buffer/,
    'append requires a buffer payload')
  t.throws(() => log.append(Buffer.alloc(0), -1n), /seq must be >= 0/,
    'append rejects negative seq')
  throwsInvalidArgument(
    () => log.append(toEntry(Buffer.alloc(0)), 1n),
    /next 0 !== 1/, 'append sequence gap')
  t.throws(() => log.append(Buffer.alloc(0), MAX_SEQ + 1n), /seq must be <=/,
    'append rejects overflow')
  throwsInvalidArgument(
    () => log.appendBatch('nope'), /data must be array/, 'batch non-array data')
  throwsInvalidArgument(
    () => log.appendBatch([]), /length > 0/, 'batch empty data')
  t.throws(() => log.appendBatch([toEntry(Buffer.alloc(0)), 'nope']), /data must be object/,
    'batch requires objects')
  t.throws(() => log.appendBatch([{ term: 1n, entry: 'nope' }]), /entry must be buffer/,
    'batch requires buffer payloads')
  throwsInvalidArgument(
    () => log.appendBatch([toEntry(Buffer.alloc(0))], 1n),
    /next 0 !== 1/, 'batch sequence gap')
  t.throws(() => log.trim(-2n), /seq must be >= -1/, 'trim rejects seq below sentinel')
  t.throws(() => log.trim(0), /seq must be bigint/, 'trim requires bigint')
  try {
    log.trim(-2n)
    t.fail('invalid trim sequence should throw')
  } catch (err) {
    t.equal(err.code, RAFT_ILLEGAL, 'caller sequence has RAFT_ILLEGAL code')
    t.equal(err.sqlCode, null, 'caller sequence has no SQLite code')
  }
  t.end()
})

test('append prevalidates every record before writing', (t) => {
  const { create } = logFixture(t, '02-record-validation')
  const log = create()
  log.open()
  const seed = toEntry('seed')
  log.append(seed)

  const cases = [
    ['null record', null],
    ['array record', []],
    ['old buffer format', Buffer.alloc(8)],
    ['missing payload', {}],
    ['null payload', { entry: null }],
    ['typed array payload', { entry: new Uint8Array(1) }],
  ]
  const exec = log.db.exec.bind(log.db)
  const insert = log._statements.insert.run.bind(log._statements.insert)
  let writes = 0
  log.db.exec = (...args) => { writes++; return exec(...args) }
  log._statements.insert.run = (...args) => { writes++; return insert(...args) }
  try {
    for (const [name, record] of cases) {
      t.throws(() => log.append(record), (err) => err.code === RAFT_ILLEGAL,
        `append rejects ${name}`)
      t.throws(() => log.appendBatch([toEntry('valid'), record]),
        (err) => err.code === RAFT_ILLEGAL, `batch rejects ${name}`)
    }
  } finally {
    delete log.db.exec
    delete log._statements.insert.run
  }
  t.equal(writes, 0, 'invalid records reach neither transaction setup nor inserts')
  t.equal(log.seq, 0n, 'invalid records leave the cached sequence unchanged')
  t.deepEqual([...log.iter()], [seed], 'invalid records leave stored history unchanged')
  t.end()
})

test('storage errors are normalized and gain operation context', (t) => {
  const { create } = logFixture(t, '02-storage-errors')
  const log = create()
  log.open()

  const appendError = new Error('insert failed')
  log._statements.insert.run = () => { throw appendError }
  try {
    log.append(toEntry('data'))
    t.fail('append should throw')
  } catch (err) {
    t.ok(err instanceof ErrorWithCode, 'append returns ErrorWithCode')
    t.notEqual(err, appendError, 'append normalizes the original error')
    t.equal(err.code, null, 'append classifies an unknown error')
    t.equal(err.sqlCode, null, 'append has no SQLite code')
    t.match(err.message, /\(log append\) insert failed/,
      'append adds operation context')
  }
  delete log._statements.insert.run

  const db = log.db
  const closeError = new Error('close failed')
  db.close = () => { throw closeError }
  try {
    log.close()
    t.fail('close should throw')
  } catch (err) {
    t.ok(err instanceof ErrorWithCode, 'close returns ErrorWithCode')
    t.notEqual(err, closeError, 'close normalizes the original error')
    t.equal(err.code, null, 'close classifies an unknown error')
    t.equal(err.sqlCode, null, 'close has no SQLite code')
    t.match(err.message, /\(log close\) close failed/,
      'close adds operation context')
  }
  t.equal(log.db, db, 'close failure retains the database handle')
  t.ok(log.isOpen, 'close failure keeps the log open')
  t.ok(log._statements, 'close failure retains prepared statements')

  delete db.close
  log.close()
  t.notOk(log.isOpen, 'close retry succeeds')
  t.equal(log.db, null, 'successful retry clears the database handle')
  t.end()
})

test('SQLite errors expose library and native error codes', (t) => {
  const { create } = logFixture(t, '02-sqlite-error-codes')
  const log = create()
  log.open()

  let sqliteError = null
  try {
    log.db.exec('SELECT * FROM missing_table')
  } catch (err) {
    sqliteError = err
  }
  t.ok(sqliteError, 'node:sqlite supplies an error')
  t.equal(sqliteError.errcode, 1, 'node:sqlite supplies the SQLite error code')

  log._statements.insert.run = () => { throw sqliteError }
  try {
    log.append(toEntry('data'))
    t.fail('SQLite append failure should throw')
  } catch (err) {
    t.ok(err instanceof ErrorWithCode, 'normalizes SQLite to ErrorWithCode')
    t.notEqual(err, sqliteError, 'does not return the native SQLite error')
    t.equal(err.code, SQLITE_ERROR, 'sets SQLITE_ERROR code')
    t.equal(err.sqlCode, sqliteError.errcode, 'copies errcode to sqlCode')
    t.equal(err.sqlCode, 1, 'preserves the numeric SQLite code')
    t.match(err.message, /\(log append\) no such table/,
      'adds operation context to the SQLite error')
  }
  delete log._statements.insert.run

  const nonSQLiteError = new Error('not SQLite')
  nonSQLiteError.code = 'E_OTHER'
  nonSQLiteError.errcode = 1
  log._statements.insert.run = () => { throw nonSQLiteError }
  try {
    log.append(toEntry('data'))
    t.fail('non-SQLite append failure should throw')
  } catch (err) {
    t.ok(err instanceof ErrorWithCode, 'normalizes external coded errors')
    t.equal(err.code, null,
      'normalizes a string source code to null')
    t.equal(err.sqlCode, null,
      'does not copy errcode from a non-SQLite error')
  }
  delete log._statements.insert.run
  t.end()
})

test('sizes detects gaps, readHead stays atomic, iter checks open, and empty image is rejected', (t) => {
  const { create } = logFixture(t, '03-hardening')
  const log = create()
  t.teardown(() => { if (log.isOpen) { log.close() } })
  log.open()
  log.append(toEntry('zero', 1n))
  log.append(toEntry('one', 2n))
  log.append(toEntry('two', 3n))
  t.deepEqual(log.sizes(0n, 10), [4, 3, 3])
  t.equal(log.termAt(-1n), null, 'termAt(-1n) returns null')
  t.equal(log.termAt(0n), 1n, 'termAt reads older entry from SQLite')
  t.equal(log.termAt(1n), 2n, 'termAt reads cached previous term')
  t.equal(log.termAt(2n), 3n, 'termAt reads cached head term')
  t.equal(log.termAt(3n), null, 'termAt past head returns null')
  log.db.exec('BEGIN')
  log.appendBatch([toEntry('three', 4n), toEntry('four', 5n)])
  log.db.exec('COMMIT')
  t.equal(log.termAt(3n), 4n, 'termAt after appendBatch caches prev term')
  t.equal(log.termAt(4n), 5n, 'termAt after appendBatch caches head term')
  log.trim(1n)
  t.equal(log.termAt(0n), 1n, 'termAt after trim reads surviving predecessor')
  t.equal(log.termAt(1n), 2n, 'termAt after trim reads new head')
  t.equal(log.termAt(2n), null, 'termAt after trim returns null past head')

  // Closing mid-iteration reports LOG_NOT_OPEN instead of TypeError.
  log.trim(-1n)
  log.db.exec('BEGIN')
  log.appendBatch(Array.from({ length: 1025 }, (_, i) => toEntry(`e${i}`, 1n)))
  log.db.exec('COMMIT')
  const it = log.iter(0n)
  for (let i = 0; i < 1024; i++) {
    t.equal(it.next().value.entry.toString(), `e${i}`)
  }
  log.close()
  t.throws(() => it.next(), (err) => err.code === LOG_NOT_OPEN, 'closed iterator throws LOG_NOT_OPEN')

  // Gap in sizes() reports LOG_CORRUPT.
  log.open()
  log.append(toEntry('zero', 1n))
  log.append(toEntry('one', 1n))
  log.append(toEntry('two', 1n))
  log.db.exec('DELETE FROM raft_log WHERE seq = 1')
  t.throws(() => log.sizes(0n, 10), (err) => err.code === LOG_CORRUPT, 'sizes detects mid-range gap')
  t.throws(() => log.sizes(1n, 10), (err) => err.code === LOG_CORRUPT, 'sizes detects missing start seq')

  // Corrupt begin row leaves prior cached head untouched if readHead throws.
  log.db.exec('DELETE FROM raft_log; INSERT INTO raft_log(seq, term, entry) VALUES (-5, 1, zeroblob(1)), (9, 2, zeroblob(2))')
  const prevSeq = log.seq
  const prevTerm = log.term
  t.throws(() => log.readHead(), (err) => err.code === LOG_CORRUPT, 'corrupt begin throws LOG_CORRUPT')
  t.equal(log.seq, prevSeq, 'failed readHead preserves cached seq')
  t.equal(log.term, prevTerm, 'failed readHead preserves cached term')
  log.close()

  // Restoring an empty SQLite image fails with LOG_CORRUPT instead of initializing fresh tables.
  const emptyLog = create()
  const emptyDb = new DatabaseSync(':memory:')
  const emptyImage = emptyDb.serialize()
  emptyDb.close()
  t.throws(() => emptyLog.open({ image: emptyImage }), (err) => err.code === LOG_CORRUPT,
    'empty restore image is rejected as LOG_CORRUPT')
  t.notOk(emptyLog.isOpen)
  t.end()
})

