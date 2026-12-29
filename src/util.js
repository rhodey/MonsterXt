import xxhash from 'xxhash-addon'
import { z } from 'zod'
import * as Err from './error.js'

const { XXHash128 } = xxhash
const HASH_BYTES = 16
function checksumWidth(name, fallback) {
  const value = process.env[name]
  if (value === undefined) return fallback
  if (!/^(?:[1-9]|1[0-6])$/.test(value)) {
    throw new Err.ErrorWithCode(`${name} must be an integer from 1 to 16`, Err.ARGUMENT_ILLEGAL)
  }
  return Number(value)
}

const FRAME_CHK_BYTES = checksumWidth('XT_CHK_FRAME', 8)
const CMD_CHK_BYTES = checksumWidth('XT_CHK_CMD', 16)
const MAX_INT = 9_223_372_036_854_775_807n
const MAX_UINT64 = 18_446_744_073_709_551_615n

// Maximum log entries per replication page.
const DEFAULT_RPL_MAX = 1024
// Payload bytes per page (32 MiB); one oversized entry is allowed.
const DEFAULT_RPL_MAX_BYTES = 32 * 1024 * 1024

const isCid = (cid) => typeof cid === 'bigint' && cid >= 1n && cid <= MAX_UINT64
const isRun = (run) => typeof run === 'string' && /^[0-9a-f]{16}$/.test(run) && run !== '0000000000000000'
const isTerm = (term) => typeof term === 'bigint' && term >= 0n && term <= MAX_INT
const isSeq = (seq) => typeof seq === 'bigint' && seq >= -1n && seq <= MAX_INT
const isSeed = (seed) => Buffer.isBuffer(seed) && seed.length === 16 &&
  seed.some((byte) => byte !== 0)

const isRpc = (msg) => msg !== null && typeof msg === 'object' &&
  !Array.isArray(msg) && !(msg instanceof Uint8Array) &&
  typeof msg.type === 'string'

const schemas = {
  id: z.string().min(1),
  cid: z.custom(isCid),
  run: z.custom(isRun),
  term: z.bigint().min(0n).max(MAX_INT),
  seq: z.bigint().min(-1n).max(MAX_INT),
  nonnegativeSeq: z.bigint().min(0n).max(MAX_INT),
  tickCount: z.bigint().min(0n).max(MAX_INT),
  timems: z.number().int().min(0),
  monoNs: z.bigint().min(0n).max(MAX_INT),
  buffer: z.custom(Buffer.isBuffer),
  bytes: z.custom((value) => value instanceof Uint8Array),
  digest: z.custom((value) => value instanceof Uint8Array && value.length === CMD_CHK_BYTES),
  hash: z.custom((value) => Buffer.isBuffer(value) && value.length === HASH_BYTES),
  checksum: z.custom((value) => Buffer.isBuffer(value) && value.length === FRAME_CHK_BYTES),
  seed: z.custom(isSeed),
  rpc: z.custom(isRpc),
}

const logRecordSchema = z.looseObject({ term: schemas.term, entry: schemas.bytes })
const logSchemas = {
  record: logRecordSchema,
  row: logRecordSchema.extend({ seq: schemas.nonnegativeSeq }),
  election: z.looseObject({ term: schemas.term, votedFor: schemas.id.nullable() }),
}

const ack_err = z.looseObject({
  type: z.enum(['ack', 'err']), cid: schemas.cid, term: schemas.term,
})
const raftSchemas = {
  ack_err,
  voteRequest: z.looseObject({
    type: z.literal('vote_request'), term: schemas.term,
    termP: schemas.seq, seqP: schemas.seq,
    cid: schemas.cid,
  }).refine((msg) => (msg.seqP === -1n) === (msg.termP === -1n), { path: ['seqP'] }),
  vote: z.looseObject({
    type: z.literal('vote'), term: schemas.term, voteGranted: z.boolean(),
    cid: schemas.cid,
  }),
  commit: z.looseObject({
    type: z.literal('commit'), term: schemas.term, seq: schemas.nonnegativeSeq,
  }),
  append: z.looseObject({
    type: z.literal('append'),
    cid: schemas.cid,
    term: schemas.term,
    seqP: schemas.seq,
    termP: schemas.seq,
    commitSeq: schemas.seq,
    run: schemas.run,
    repairRequired: z.boolean(),
    runActive: z.boolean(),
    data: z
      .array(z.looseObject({ term: schemas.term, entry: schemas.buffer }))
      .min(1)
      .optional(),
    replCancelled: z.boolean().optional(),
  }).refine((msg) => msg.data === undefined
    ? msg.replCancelled !== undefined : msg.replCancelled === undefined,
  { path: ['replCancelled'] }).refine((msg) => msg.seqP < MAX_INT &&
    (msg.data === undefined || msg.seqP + BigInt(msg.data.length) <= MAX_INT),
  { path: ['seqP'] }),
}
const peerSchema = z.looseObject({
  from: schemas.id,
  type: z.string(),
  run: schemas.run.nullable()
})

function normalizeRaftOptions(opts = {}) {
  const options = {
    ...opts,
    electionTimeout: opts.electionTimeout === undefined ? 100 : opts.electionTimeout,
    appendTimeout: opts.appendTimeout === undefined ? 300 : opts.appendTimeout,
    rpcMax: opts.rpcMax === undefined ? DEFAULT_RPL_MAX : opts.rpcMax,
    rpcMaxBytes: opts.rpcMaxBytes === undefined ? DEFAULT_RPL_MAX_BYTES : opts.rpcMaxBytes,
    clockSyncInterval: opts.clockSyncInterval === undefined ? 500 : opts.clockSyncInterval,
  }
  for (const name of ['electionTimeout', 'appendTimeout', 'rpcMax', 'rpcMaxBytes']) {
    if (!Number.isSafeInteger(options[name]) || options[name] < (name === 'electionTimeout' ? 10 : 1)) {
      throw new Err.ErrorWithCode(`${name} is illegal`, Err.ARGUMENT_ILLEGAL)
    }
  }
  if (!Number.isSafeInteger(options.clockSyncInterval) || options.clockSyncInterval < 0) {
    throw new Err.ErrorWithCode('clockSyncInterval must be a non-negative safe integer', Err.ARGUMENT_ILLEGAL)
  }
  return options
}

const raftRetryMs = (electionTimeout) => Math.max(2, electionTimeout * 0.1)
const raftRpcTimeout = (electionTimeout) => electionTimeout * 0.3

// The native addon requires Buffers. Preserve the exact view without copying.
const asBuffer = (bytes) => Buffer.isBuffer(bytes) ? bytes :
  Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)

// XXH3-128, seed zero, canonical big-endian output.
const hash = (bytes) => XXHash128.hash(asBuffer(bytes))
const cmdHash = (bytes) => hash(bytes).subarray(0, CMD_CHK_BYTES)

function hashParts(...parts) {
  const hasher = new XXHash128(Buffer.alloc(8))
  for (const part of parts) { hasher.update(asBuffer(part)) }
  return hasher.digest()
}

const oneShot = () => {
  let resolvePromise = null
  let rejectPromise = null
  let settled = false
  const promise = new Promise((resolve, reject) => {
    resolvePromise = resolve
    rejectPromise = reject
  })
  return {
    get settled() {
      return settled
    },
    resolve(value) {
      if (settled) { return false }
      settled = true
      resolvePromise(value)
      return true
    },
    reject(err) {
      if (settled) { return false }
      settled = true
      rejectPromise(err)
      return true
    },
    promise,
  }
}

function firstIssue(issues) {
  const issue = issues[0]
  if (issue.code !== 'invalid_union' || !issue.errors?.length) { return issue }
  // Prefer the branch whose literal tags matched before reporting its field.
  const branch = issue.errors.find((errors) =>
    !errors.some((error) => error.code === 'invalid_value')) ?? issue.errors[0]
  const nested = firstIssue(branch)
  return { ...nested, path: [...issue.path, ...nested.path] }
}

function validate(schema, value, label, code = Err.RPC_ILLEGAL) {
  if (schema.validate(value)) { return value }
  const issue = firstIssue(schema.safeParse(value).error.issues)
  const path = issue.path.reduce((text, key) => {
    if (typeof key === 'number') { return `${text}[${key}]` }
    const separator = text ? '.' : ''
    return `${text}${separator}${String(key)}`
  }, '')
  const problem = code === Err.LOG_CORRUPT || code === Err.MONSTER_CORRUPT ? 'corrupt' : 'illegal'
  const location = path ? `${label} ${path}` : label
  throw new Err.ErrorWithCode(`${location} is ${problem}`, code)
}

function envPositiveInt(name, fallback) {
  const value = process.env[name]
  if (value === undefined) { return fallback }
  if (!/^[1-9]\d*$/.test(value)) {
    throw new Err.ErrorWithCode(`${name} must be a positive safe integer`, Err.ARGUMENT_ILLEGAL)
  }
  const parsed = Number(value)
  if (!Number.isSafeInteger(parsed) || parsed < 1) {
    throw new Err.ErrorWithCode(`${name} must be a positive safe integer`, Err.ARGUMENT_ILLEGAL)
  }
  return parsed
}

export {
  MAX_UINT64,
  isCid, isRun, isTerm, isSeq, isSeed,
  isRpc,
  schemas, logSchemas, raftSchemas, peerSchema, validate,
  normalizeRaftOptions, raftRetryMs, raftRpcTimeout,
  HASH_BYTES, FRAME_CHK_BYTES, CMD_CHK_BYTES, asBuffer, hash, cmdHash, hashParts,
  oneShot, envPositiveInt,
}
