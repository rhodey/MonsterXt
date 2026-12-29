import { z } from 'zod'
import * as Err from './error.js'
import { schemas, validate, asBuffer, CMD_CHK_BYTES, cmdHash, hashParts } from './util.js'
import * as wire from './wire.js'
import * as wirePeer from './wire-peer.js'
import * as utilr from './repair/utilr.js'

const requestSchema = z.looseObject({ type: z.string(), cid: schemas.cid })
const helloSchema = requestSchema.extend({ type: z.literal('hello'), seed: schemas.seed })
const wasmIdSchema = z.looseObject({ moduleHash: schemas.hash, ramHash: schemas.hash })
const openAckSchema = requestSchema.extend({
  type: z.literal('ack'), moduleHash: schemas.hash, ramHash: schemas.hash,
})
const ackErrSchema = requestSchema.extend({ type: z.enum(['ack', 'err']) })
const clientAckErrSchema = z.looseObject({ type: z.enum(['ack', 'err']), clientId: schemas.cid })
const completionSchema = z.looseObject({ tickCount: schemas.tickCount })
const applyReplySchema = ackErrSchema.extend({ tickCount: schemas.tickCount })
const inputSchema = requestSchema.extend({
  tickCount: schemas.tickCount, timems: schemas.timems, monoNs: schemas.monoNs,
})
const inputSchemas = {
  start: inputSchema.extend({ frame: schemas.buffer }),
  tick: inputSchema,
  sample: inputSchema.extend({ data: schemas.buffer }),
  cluster_message: inputSchema.extend({ frame: schemas.buffer }),
  append: inputSchema.extend({ clientId: schemas.cid, items: z.array(schemas.buffer).min(1) }),
  drain: inputSchema.extend({ clientId: schemas.cid }),
  apply_result: inputSchema.extend({ frame: schemas.buffer }),
  ...Object.fromEntries(Object.entries(utilr.repairInputSchemas).map(([type, schema]) =>
    [type, inputSchema.extend(schema.shape)])),
}
const envelopeSchema = z.looseObject({ to: schemas.id, message: schemas.rpc })
const outputCompletionSchema = completionSchema.extend({ outputs: z.array(schemas.buffer) })
const checksumCompletionSchema = completionSchema.extend({ outputs: z.array(schemas.checksum) })
const statusSchema = z.looseObject({
  state: z.enum(['follower', 'candidate', 'leader']), leader: schemas.id.nullable(),
  term: schemas.term, seq: schemas.seq, commitSeq: schemas.seq,
  followers: z.array(schemas.id), run: schemas.run.nullable(),
})
const eventSchema = z.looseObject({ type: z.enum(['change', 'commit', 'cmd', 'sync']), status: statusSchema })
const eventSchemas = {
  change: eventSchema,
  commit: eventSchema.extend({ seq: schemas.nonnegativeSeq }),
  cmd: eventSchema.extend({ cmdSeq: schemas.nonnegativeSeq, cmdCount: z.number().int().min(0) }),
  sync: eventSchema.extend({ cmdSeq: schemas.nonnegativeSeq, syncSeq: schemas.nonnegativeSeq,
    quorum: z.boolean(), agree: z.array(schemas.id), disagree: z.array(schemas.id),
    values: z.array(schemas.bytes).nullable() }),
}
const executeSchema = requestSchema.extend({ type: z.literal('execute'), run: schemas.run,
  seq: schemas.nonnegativeSeq, tickCount: schemas.tickCount,
  entryHash: schemas.digest, items: z.array(schemas.buffer).min(1) })
const outcomeSchema = z.tuple([z.literal(0), schemas.bytes])
const cmdSchema = z.looseObject({
  type: z.literal('cmd'),
  items: z.array(schemas.bytes).min(1),
  matchIndex: z.array(schemas.seq)
})
const syncSchema = z.looseObject({
  type: z.literal('sync'),
  cmdSeq: schemas.nonnegativeSeq,
  quorum: z.literal(true),
  digest: schemas.digest,
  agree: z.array(schemas.id),
  disagree: z.array(schemas.id)
})
const monsterSchemas = {
  outcome: outcomeSchema,
  outcomes: z.array(outcomeSchema),
  cmd: cmdSchema,
  sync: syncSchema,
  commandResult: z.looseObject({
    run: schemas.run,
    cmdSeq: schemas.nonnegativeSeq,
    results: z.array(outcomeSchema)
  }),
  forwarded: z.looseObject({ cid: schemas.cid, term: schemas.term, items: z.array(schemas.bytes).min(1) }),
  outcomeRequest: z.looseObject({ cmdSeq: schemas.nonnegativeSeq }),
  outcomeReport: z.looseObject({ cmdSeq: schemas.nonnegativeSeq, digest: schemas.digest })
}

const digestEntry = (run, seq, buffer) => hashParts(wire.encodePayload([run, seq]), buffer).subarray(0, CMD_CHK_BYTES)
// Use the same sequence encoding in msgpackr and rmp-serde, including above 2^53.
const digestCmd = (run, seq, moduleHash, ramHash, outcomes) =>
  cmdHash(wire.encodePayload([run, seq.toString(), moduleHash, ramHash, outcomes]))
const digestCheckpoint = (run, seq, moduleHash, ramHash) =>
  cmdHash(wire.encodePayload([run, seq.toString(), moduleHash, ramHash]))
function normalizeKeepOptions(opts = {}) {
  const { keepTarget = 1_000, keepTrigger = 1_500 } = opts
  if (keepTarget === 0) return null
  if (
    !Number.isSafeInteger(keepTarget) ||
    !Number.isSafeInteger(keepTrigger) ||
    keepTarget < 2 ||
    keepTrigger <= keepTarget
  ) {
    throw new Err.ErrorWithCode('keep options are illegal', Err.ARGUMENT_ILLEGAL)
  }
  return { target: BigInt(keepTarget), trigger: BigInt(keepTrigger) }
}
function decodeEntry(bytes) {
  const entry = wire.decodePayload(bytes)
  let schema
  if (entry?.type === 'cmd') schema = cmdSchema
  else if (entry?.type === 'sync') schema = syncSchema
  else if (entry?.type === 'repair_begin') schema = utilr.repairBeginSchema
  else throw new Err.ErrorWithCode('unknown log entry type', Err.MONSTER_CORRUPT)
  return validate(schema, entry, 'log entry', Err.MONSTER_CORRUPT)
}
function validateCmdEntry(node, entry, seq) {
  validate(cmdSchema, entry, 'CMD entry', Err.MONSTER_CORRUPT)
  if (entry.matchIndex.length !== node.nodes.length || entry.matchIndex.some((match) => match >= seq)) {
    throw new Err.ErrorWithCode('CMD matchIndex is corrupt', Err.MONSTER_CORRUPT)
  }
}
function validateSyncEntry(node, entry) {
  validate(syncSchema, entry, 'SYNC entry', Err.MONSTER_CORRUPT)
  for (const name of ['agree', 'disagree']) {
    if (
      !entry[name].every(
        (id, index) => node.nodes.includes(id) && (index === 0 || entry[name][index - 1] < id)
      )
    ) {
      throw new Err.ErrorWithCode('SYNC member list is corrupt', Err.MONSTER_CORRUPT)
    }
  }
  if (entry.agree.length < node.quorum || entry.agree.some((id) => entry.disagree.includes(id))) {
    throw new Err.ErrorWithCode('SYNC quorum is corrupt', Err.MONSTER_CORRUPT)
  }
  return { agree: entry.agree, disagree: entry.disagree }
}
function commandBytes(items, nodes) {
  let maxNodeIdBytes = 0
  for (const id of nodes) {
    const bytes = Buffer.byteLength(id, 'utf8')
    if (bytes > maxNodeIdBytes) { maxNodeIdBytes = bytes }
  }
  return items.reduce(
    (total, item) => total + item.byteLength + 6,
    256 + 2 * maxNodeIdBytes + 9 * nodes.length,
  )
}

function validateCommandResult(msg, count, lengthCode = Err.MONSTER_ILLEGAL) {
  validate(monsterSchemas.commandResult, msg, 'command result')
  if (msg.results.length !== count)
    throw new Err.ErrorWithCode('command result count is illegal', lengthCode)
  return msg
}
const validateOutcomeRequestMsg = (msg) => validate(monsterSchemas.outcomeRequest, msg, 'outcome request')
const validateOutcomeMsg = (msg) => validate(monsterSchemas.outcomeReport, msg, 'outcome report')

const fail = (message, code = Err.RPC_ILLEGAL) => { throw new Err.ErrorWithCode(message, code) }
const isInputType = type => typeof type === 'string' && Object.hasOwn(inputSchemas, type)
const validateAckErr = message => validate(ackErrSchema, message, 'local ack_err')
const validateClientAckErr = message => validate(clientAckErrSchema, message, 'client ack_err')
const validateExecute = message => validate(executeSchema, message, 'Apply command')
const parseOutput = payload => validate(envelopeSchema, wire.decodePayload(payload), 'output')

function validateRequest(message) {
  if (message?.type === 'hello') { return validate(helloSchema, message, 'hello') }
  if (message?.type === 'repair_install') { return validate(utilr.installSchema, message, 'DB1 install') }
  return validate(requestSchema.extend({ type: z.enum(['open', 'close']) }), message, 'local request')
}

function validateApplyRequest(message) {
  if (message?.type === 'execute') { return validateExecute(message) }
  if (typeof message?.type === 'string' && Object.hasOwn(utilr.localApplyRequests, message.type)) {
    return validate(utilr.localApplyRequests[message.type], message, 'Apply repair')
  }
  return validateRequest(message)
}

function validateLocalAckErr(message, request, role) {
  if (message.type === 'err') { return message }
  const procInput = isInputType(request.type)
  if (procInput) {
    validate(role === 'procA' ? outputCompletionSchema : checksumCompletionSchema, message, 'Proc completion')
  } else if (request.type === 'execute') {
    validate(completionSchema, message, 'Apply ACK')
  } else if (role === 'apply' && request.type === 'open') {
    validate(wasmIdSchema, message, 'Apply WASM ID')
  } else if (request.type === 'repair_install') {
    utilr.validateRepairInstallResult(message, request)
  }
  if ((procInput || request.type === 'execute') && message.tickCount !== request.tickCount) {
    fail('completion tickCount is illegal', Err.MONSTER_ILLEGAL)
  }
  return message
}

function validateEvent(message, nodes, id) {
  const type = message?.type
  const schema = typeof type === 'string' && Object.hasOwn(eventSchemas, type)
    ? eventSchemas[type] : eventSchema
  validate(schema, message, 'event')
  const { leader, followers } = message.status
  if (leader !== null && !nodes.includes(leader)) { fail('event leader is illegal') }
  if (!followers.every((peer, index) => peer !== id && nodes.includes(peer) && (index === 0 || followers[index - 1] < peer))) {
    fail('event followers are illegal')
  }
  if (message.type === 'sync') {
    for (const name of ['agree', 'disagree']) {
      if (!message[name].every((peer, index) => nodes.includes(peer) && (index === 0 || message[name][index - 1] < peer))) {
        fail(`sync event ${name} is illegal`)
      }
    }
    if ((!message.quorum && message.agree.length > 0) ||
        message.agree.some((peer) => message.disagree.includes(peer))) {
      fail('sync event decision is illegal')
    }
    if (!message.quorum && message.values !== null) {
      fail('sync event values require quorum')
    }
  }
  return message
}

function parseProcRequest(message, id, nodes) {
  const parsed = {
    message, clusterMessage: null, warning: null, applyReply: null, repairReply: null, wasmId: null,
  }
  if (!isInputType(message?.type)) { validateRequest(message); return parsed }
  validate(inputSchemas[message.type], message, 'Proc input')
  if (message.type === 'start') {
    const payload = wire.verifyFrame(message.frame)
    const reply = validate(openAckSchema, wire.decodePayload(payload), 'Proc start open')
    parsed.wasmId = { moduleHash: reply.moduleHash, ramHash: reply.ramHash }
    return parsed
  }
  if (message.type === 'apply_result') {
    const payload = wire.verifyFrame(message.frame)
    const reply = wire.decodePayload(payload)
    parsed.applyReply = validate(applyReplySchema, reply, 'Proc apply_result')
    return parsed
  }
  if (Object.hasOwn(utilr.repairReplySchemas, message.type)) {
    const payload = wire.verifyFrame(message.frame)
    const reply = wire.decodePayload(payload)
    parsed.repairReply = validate(utilr.repairReplySchemas[message.type], reply, `Proc ${message.type}`)
    return parsed
  }
  if (message.type !== 'cluster_message') { return parsed }
  const payload = wire.verifyFrame(message.frame)
  try {
    const envelope = wirePeer.decodePeer(payload)
    const from = envelope.message.from
    if (envelope.to !== id || !nodes.includes(from) || from === id) { fail('Proc cluster envelope is illegal') }
    parsed.clusterMessage = envelope.message
  } catch (err) { parsed.warning = Err.wrapError(err, null, 'cluster frame: ') }
  return parsed
}

export {
  monsterSchemas, validateApplyRequest, validateAckErr, validateClientAckErr,
  parseProcRequest, validateExecute, validateLocalAckErr,
  parseOutput, validateEvent, validateCommandResult, commandBytes, decodeEntry,
  asBuffer, digestCheckpoint, digestCmd, digestEntry, isInputType,
  validateOutcomeRequestMsg, validateOutcomeMsg, validateCmdEntry, validateSyncEntry,
  normalizeKeepOptions,
}
