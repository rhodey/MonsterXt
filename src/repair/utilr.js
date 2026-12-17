import { z } from 'zod'
import * as Err from '../error.js'
import { schemas, validate, asBuffer } from '../util.js'

const requestSchema = z.looseObject({ type: z.string(), cid: schemas.cid })
const ackErrSchema = requestSchema.extend({ type: z.enum(['ack', 'err']) })
const repairBeginSchema = z.looseObject({
  type: z.literal('repair_begin'),
  target: schemas.id,
  repairNonce: schemas.run
})
const clusterRequests = {
  repair_request: z.looseObject({ cid: schemas.cid, repairNonce: schemas.run }),
  repair_status: z.looseObject({ cid: schemas.cid, seq: schemas.nonnegativeSeq.nullable().optional(), repairNonce: schemas.run }),
  repair_read: z.looseObject({
    cid: schemas.cid,
    seq: schemas.nonnegativeSeq,
    source: z.enum(['db1', 'ram']),
    start: z.number().int().min(0),
    count: z.number().int().min(1),
    repairNonce: schemas.run
  }),
  repair_installed: z.looseObject({ cid: schemas.cid, seq: schemas.nonnegativeSeq, repairNonce: schemas.run }),
  repair_cancel: z.looseObject({ seq: schemas.nonnegativeSeq.nullable().optional(), repairNonce: schemas.run }),
  repair_report: z.looseObject({
    cid: schemas.cid,
    seq: schemas.nonnegativeSeq,
    checkpointDigest: schemas.digest
  })
}

const repairBase = requestSchema.extend({ run: schemas.run, seq: schemas.nonnegativeSeq })
const localApplyRequests = {
  repair_ram_pin: repairBase,
  repair_ram_read: repairBase.extend({ offset: z.number().int().min(0), length: z.number().int().min(1) }),
  repair_ram_release: repairBase,
  repair_ram_stage: repairBase.extend({ checkpointDigest: schemas.digest,
    size: z.number().int().min(0), offset: z.number().int().min(0), data: schemas.buffer }),
  repair_ram_install: repairBase.extend({ checkpointDigest: schemas.digest }),
}
const installSchema = requestSchema.extend({ type: z.literal('repair_install'), run: schemas.run,
  seq: schemas.nonnegativeSeq, digest: schemas.digest })
const installResultSchema = z.looseObject({ run: schemas.run, seq: schemas.nonnegativeSeq, digest: schemas.digest })
const repairReplySchemas = {
  repair_install_result: requestSchema.extend({
    type: z.literal('ack'), run: schemas.run, seq: schemas.nonnegativeSeq,
    moduleHash: schemas.hash, ramHash: schemas.hash,
  }),
}
const repairInputSchemas = {
  repair_install_result: z.looseObject({ frame: schemas.buffer }),
}
for (const type of ['repair_ram_pin', 'repair_ram_read', 'repair_ram_release', 'repair_ram_stage']) {
  repairReplySchemas[`${type}_result`] = ackErrSchema
  repairInputSchemas[`${type}_result`] = z.looseObject({ frame: schemas.buffer })
}

function normalizeRepairOptions(opts = {}) {
  const { repairPages = 128, repairTimeout = 10_000 } = opts
  if (
    !Number.isSafeInteger(repairPages) ||
    repairPages < 1 ||
    repairPages > 0xffff_fffe ||
    !Number.isSafeInteger(repairTimeout) ||
    repairTimeout < 1
  ) {
    throw new Err.ErrorWithCode('repair options are illegal', Err.ARGUMENT_ILLEGAL)
  }
  return { repairPages, repairTimeout }
}

function validateRepairInstallResult(message, request) {
  validate(installResultSchema, message, 'DB1 install ACK')
  if (message.run !== request.run || message.seq !== request.seq ||
      !asBuffer(message.digest).equals(asBuffer(request.digest))) {
    throw new Err.ErrorWithCode('DB1 install completion does not match request', Err.MONSTER_ILLEGAL)
  }
}

export {
  normalizeRepairOptions, repairBeginSchema, clusterRequests, localApplyRequests,
  installSchema, repairInputSchemas, repairReplySchemas, validateRepairInstallResult,
}
