import { z } from 'zod'
import * as Err from './error.js'
import * as util from './util.js'
import { digestEntry } from './utilm.js'

const metaFields = z.looseObject({
  run: util.schemas.run.nullable(),
  pending_cmd_seq: util.schemas.nonnegativeSeq.nullable(),
  repair_state: z.literal([
    BigInt(Err.REPAIR_NONE), BigInt(Err.REPAIR_NO_QUORUM),
    BigInt(Err.REPAIR_OUTSIDE), BigInt(Err.REPAIR_NO_REPL),
  ]),
})
const initialMetaSchema = metaFields.extend({
  applied_seq: z.literal(-1n), applied_entry_hash: z.null(), applied_local_digest: z.null(),
})
const appliedMetaSchema = metaFields.extend({
  run: util.schemas.run,
  applied_seq: util.schemas.nonnegativeSeq,
  applied_entry_hash: util.schemas.digest, applied_local_digest: util.schemas.digest,
})
const receiptSchema = z.looseObject({
  seq: util.schemas.nonnegativeSeq,
  entry_hash: util.schemas.digest, local_digest: util.schemas.digest,
})

function validateReceipt(receipt) {
  return util.validate(receiptSchema, receipt, 'apply receipt', Err.MONSTER_CORRUPT)
}

function createMeta(db) {
  db.exec(`
    CREATE TABLE monsterft_meta (
      id INTEGER PRIMARY KEY CHECK (id = 1),
      run TEXT,
      applied_seq INTEGER NOT NULL,
      applied_entry_hash BLOB,
      applied_local_digest BLOB,
      pending_cmd_seq INTEGER,
      repair_state INTEGER NOT NULL,
      CHECK (
        (applied_seq = -1 AND applied_entry_hash IS NULL AND applied_local_digest IS NULL) OR
        (applied_seq >= 0 AND length(applied_entry_hash) = ${util.CMD_CHK_BYTES} AND length(applied_local_digest) = ${util.CMD_CHK_BYTES})
      ),
      CHECK (pending_cmd_seq IS NULL OR (pending_cmd_seq >= 0 AND pending_cmd_seq <= applied_seq))
    ) STRICT;
    INSERT INTO monsterft_meta
      (id, run, applied_seq, applied_entry_hash, applied_local_digest, pending_cmd_seq, repair_state)
      VALUES (1, NULL, -1, NULL, NULL, NULL, 0);
  `)
}

function readMeta(db) {
  const table = db.prepare("SELECT type FROM sqlite_schema WHERE name = 'monsterft_meta'").get()
  if (table?.type !== 'table') {
    throw new Err.ErrorWithCode('meta table is missing', Err.MONSTER_CORRUPT)
  }
  const rows = db.prepare('SELECT * FROM monsterft_meta').all()
  if (rows.length !== 1 || rows[0].id !== 1n) {
    throw new Err.ErrorWithCode('meta row is missing or not singleton', Err.MONSTER_CORRUPT)
  }
  const schema = rows[0].applied_seq === -1n ? initialMetaSchema : appliedMetaSchema
  util.validate(schema, rows[0], 'DB1 meta', Err.MONSTER_CORRUPT)
  const { id, ...meta } = rows[0]
  if (meta.pending_cmd_seq !== null && meta.pending_cmd_seq > meta.applied_seq) {
    throw new Err.ErrorWithCode('pending command sequence is corrupt', Err.MONSTER_CORRUPT)
  }
  return meta
}

function verifyEntry(db, run, seq, hash, name = 'applied') {
  const row = db.prepare('SELECT term, entry FROM raft_log WHERE seq = ?').get(seq)
  if (row === undefined) {
    throw new Err.ErrorWithCode(`${name} log entry not found`, Err.MONSTER_CORRUPT)
  }
  util.validate(util.logSchemas.record, row, 'stored log', Err.LOG_CORRUPT)
  if (!Buffer.from(hash).equals(digestEntry(run, seq, row.entry))) {
    throw new Err.ErrorWithCode(`${name} entry hash does not match`, Err.MONSTER_CORRUPT)
  }
}

function copyApplyInto(db, receipt) {
  validateReceipt(receipt)
  try {
    const result = db.prepare(`
      UPDATE monsterft_meta SET applied_seq = ?, applied_entry_hash = ?,
        pending_cmd_seq = ?, applied_local_digest = ?
      WHERE id = 1 AND applied_seq = ? AND pending_cmd_seq IS NULL
    `).run(receipt.seq, receipt.entry_hash, receipt.seq === 0n ? null : receipt.seq,
      receipt.local_digest, receipt.seq - 1n)
    if (result.changes !== 1n) {
      throw new Err.ErrorWithCode('update count not one', Err.SQLITE_ERROR)
    }
  } catch (err) { throw Err.wrapError(err, Err.SQLITE_ERROR, 'DB1 copy apply ') }
}

export { createMeta, readMeta, verifyEntry, validateReceipt, copyApplyInto }
