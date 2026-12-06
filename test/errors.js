import test from 'tape'
import { DatabaseSync } from 'node:sqlite'
import { APPLY_ERROR, ARGUMENT_ILLEGAL, SQLITE_ERROR, RPC_TIMEOUT, REPAIR_NO_REPL, REPAIR_OUTCOME_TIMEOUT, LOCAL_DISAGREE, ErrorWithCode, wrapError, ErrorCodes } from '../src/error.js'
import { encodeFrame, decodeFrame, errorToWire, errorFromWire } from '../src/wire.js'

test('cancelled replication repair errors survive the public and wire boundaries', (t) => {
  t.equal(ErrorCodes.REPAIR_NO_REPL, REPAIR_NO_REPL)
  t.equal(REPAIR_NO_REPL, 10021)
  t.equal(ErrorCodes.LOCAL_DISAGREE, LOCAL_DISAGREE)
  t.equal(LOCAL_DISAGREE, 10028)
  t.notOk(Object.hasOwn(ErrorCodes, 'LOCAL_DIVERGENCE'))
  t.ok(Object.isFrozen(ErrorCodes))
  const error = new ErrorWithCode('repair required', ErrorCodes.REPAIR_NO_REPL)
  const message = decodeFrame(encodeFrame(errorToWire(error, false)))
  t.deepEqual(message, { message: 'repair required', code: REPAIR_NO_REPL, sqlCode: null })
  const received = errorFromWire(message)
  t.ok(received instanceof ErrorWithCode)
  t.equal(received.code, ErrorCodes.REPAIR_NO_REPL)
  t.equal(received.message, error.message)
  t.end()
})

test('Xt outcome timeout has a distinct public and wire error code', (t) => {
  t.equal(REPAIR_OUTCOME_TIMEOUT, 11_000, 'starts the Xt-only error range')
  t.equal(ErrorCodes.REPAIR_OUTCOME_TIMEOUT, REPAIR_OUTCOME_TIMEOUT)
  t.notOk(Object.hasOwn(ErrorCodes, 'REPAIR_STARTUP'), 'drops the unused startup code')
  const error = new ErrorWithCode('command outcome timeout', REPAIR_OUTCOME_TIMEOUT)
  const received = errorFromWire(decodeFrame(encodeFrame(errorToWire(error, false))))
  t.equal(received.code, REPAIR_OUTCOME_TIMEOUT, 'preserves the timeout classification')
  t.equal(received.message, error.message)
  t.end()
})

test('RPC timeout has its shared public and wire error code', (t) => {
  t.equal(RPC_TIMEOUT, 10_035)
  t.equal(ErrorCodes.RPC_TIMEOUT, RPC_TIMEOUT)
  const error = new ErrorWithCode('repair_report timeout', RPC_TIMEOUT)
  const received = errorFromWire(decodeFrame(encodeFrame(errorToWire(error, false))))
  t.equal(received.code, RPC_TIMEOUT)
  t.equal(received.message, error.message)
  t.end()
})

test('wrapError normalizes errors and accepts code and prefix', (t) => {
  const plain = new Error('plain error')
  const normalized = wrapError(plain)
  t.ok(normalized instanceof ErrorWithCode, 'returns ErrorWithCode')
  t.notEqual(normalized, plain, 'normalizes a plain error')
  t.equal(normalized.message, 'plain error', 'null prefix preserves the message')
  t.equal(normalized.code, null, 'uses null')
  t.equal(normalized.sqlCode, null, 'has no SQLite code')
  t.equal(normalized.stack, plain.stack, 'preserves the original stack')

  const coded = new ErrorWithCode('coded error', ARGUMENT_ILLEGAL)
  const codedStack = coded.stack
  const prefixed = wrapError(coded, null, 'prefix - ')
  t.equal(prefixed, coded, 'retains an ErrorWithCode')
  t.equal(prefixed.message, 'prefix - coded error', 'adds a prefix')
  t.equal(prefixed.code, ARGUMENT_ILLEGAL, 'retains its library code')
  t.equal(prefixed.stack, codedStack, 'preserves the stack while prefixing its message')

  const sqlite = new Error('SQLite error')
  sqlite.code = 'ERR_SQLITE_ERROR'
  sqlite.errcode = 5
  const normalizedSQLite = wrapError(sqlite)
  t.equal(normalizedSQLite.code, SQLITE_ERROR,
    'classifies a SQLite error')
  t.equal(normalizedSQLite.sqlCode, 5, 'copies the SQLite error code')
  t.equal(normalizedSQLite.stack, sqlite.stack, 'preserves the SQLite error stack')

  const sqliteWithSqlCode = new Error('SQLite error with normalized metadata')
  sqliteWithSqlCode.code = 'ERR_SQLITE_ERROR'
  sqliteWithSqlCode.errcode = 5
  sqliteWithSqlCode.sqlCode = 7
  const normalizedSQLiteWithSqlCode = wrapError(sqliteWithSqlCode)
  t.equal(normalizedSQLiteWithSqlCode.sqlCode, 7,
    'prefers an existing sqlCode over native errcode')

  const response = wrapError({
    msg: 'RPC error', code: ARGUMENT_ILLEGAL, sqlCode: 9,
  })
  t.equal(response.message, 'RPC error', 'uses msg when message is missing')
  t.equal(response.code, ARGUMENT_ILLEGAL, 'preserves an RPC error code')
  t.equal(response.sqlCode, 9, 'preserves an RPC sqlCode')

  const overridden = wrapError(new Error('overridden'), ARGUMENT_ILLEGAL)
  t.equal(overridden.code, ARGUMENT_ILLEGAL, 'uses an explicit code')

  const numeric = new Error('numeric code')
  numeric.code = 12_345
  numeric.sqlCode = 7
  const normalizedNumeric = wrapError(numeric)
  t.equal(normalizedNumeric.code, 12_345,
    'preserves a safe-integer source code')
  t.equal(normalizedNumeric.sqlCode, 7,
    'preserves a safe-integer source SQLite code')

  for (const code of [null, 'E_EXTERNAL', 1.5, Number.MAX_SAFE_INTEGER + 1]) {
    const invalid = new Error('invalid code')
    invalid.code = code
    const normalizedInvalid = wrapError(invalid)
    t.ok(normalizedInvalid instanceof ErrorWithCode,
      `normalizes source code ${String(code)} to ErrorWithCode`)
    t.equal(normalizedInvalid.code, null,
      `normalizes source code ${String(code)} to null`)
  }
  t.equal(wrapError(new Error('invalid override'), 'E_OVERRIDE').code,
    null, 'normalizes an invalid explicit override to null')

  for (const sqlCode of ['5', 1.5, Number.MAX_SAFE_INTEGER + 1]) {
    const invalidSql = new ErrorWithCode(
      'invalid SQLite code', ARGUMENT_ILLEGAL, sqlCode)
    t.equal(wrapError(invalidSql), invalidSql,
      `reuses ErrorWithCode with sqlCode ${String(sqlCode)}`)
    t.equal(invalidSql.sqlCode, null,
      `normalizes sqlCode ${String(sqlCode)} to null`)
  }

  const invalidSQLite = new Error('SQLite error without numeric metadata')
  invalidSQLite.code = 'ERR_SQLITE_ERROR'
  invalidSQLite.errcode = '5'
  const normalizedInvalidSQLite = wrapError(invalidSQLite)
  t.equal(normalizedInvalidSQLite.code, SQLITE_ERROR,
    'still classifies SQLite errors with invalid native metadata')
  t.equal(normalizedInvalidSQLite.sqlCode, null,
    'normalizes an invalid native SQLite code to null')
  t.end()
})

test('wrapError preserves original stacks across repeated normalization', (t) => {
  const original = new TypeError('application failure')
  const stack = original.stack
  const first = wrapError(original, SQLITE_ERROR, 'DB2 ')
  const second = wrapError(first, APPLY_ERROR, '(apply) ')
  t.equal(second, first, 'reuses an existing ErrorWithCode')
  t.equal(second.message, '(apply) DB2 application failure', 'retains message prefixes')
  t.equal(second.code, APPLY_ERROR, 'retains the latest code override')
  t.equal(second.stack, stack, 'keeps every original frame and the original TypeError header')
  t.equal(original.message, 'application failure', 'does not mutate the source TypeError')
  t.notOk(Object.hasOwn(second, 'cause'), 'adds no cause property')

  const unread = new ErrorWithCode('stack not read yet')
  const prefixed = wrapError(unread, APPLY_ERROR, '(apply) ')
  t.equal(prefixed.stack.split('\n')[0], 'Error: stack not read yet',
    'captures a lazy stack before mutating the message')
  t.equal(prefixed.message, '(apply) stack not read yet', 'still updates the message')
  t.end()
})

test('wrapError keeps its fallback for thrown values without string stacks', (t) => {
  for (const value of [null, undefined, 'failure', 42,
    { message: 'missing stack' }, { message: 'invalid stack', stack: 42 }]) {
    const err = wrapError(value)
    t.ok(err instanceof ErrorWithCode, 'normalizes the thrown value')
    t.equal(typeof err.stack, 'string', 'retains a generated fallback stack')
    t.equal(err.code, null, 'retains the normalized code')
  }
  const empty = wrapError({ message: 'empty stack', stack: '' })
  t.equal(empty.stack, '', 'preserves even an explicitly empty string stack')
  t.end()
})

test('wrapError preserves a native SQLite exception stack and numeric codes', (t) => {
  const db = new DatabaseSync(':memory:')
  let original = null
  try {
    db.exec('SELECT * FROM missing_stack_test_table')
  } catch (err) {
    original = err
  } finally {
    db.close()
  }
  t.ok(original, 'SQLite throws the expected exception')
  const wrapped = wrapError(original, null, 'DB2 ')
  t.equal(wrapped.stack, original.stack, 'preserves the native exception trace')
  t.equal(wrapped.message, `DB2 ${original.message}`, 'retains the contextual message')
  t.equal(wrapped.code, SQLITE_ERROR, 'normalizes the native SQLite code')
  t.equal(wrapped.sqlCode, original.errcode, 'preserves the native numeric SQLite code')
  t.end()
})

