import * as Err from './error.js'
import * as util from './util.js'
import * as sql from './utils.js'
import { SQLiteLog } from './log.js'
import { digestEntry, decodeEntry } from './utilm.js'

class ProtocolStore {
  constructor(opts = {}) {
    this.opts = opts
    this.log = new SQLiteLog(opts)
  }

  get db() { return this.log.db }
  open() { this.log.open({ initialize: sql.createMeta }) }
  close() { this.log.close() }
  load() { return sql.readMeta(this.db) }

  saveRun(run) {
    util.validate(util.schemas.run, run, 'run', Err.MONSTER_ILLEGAL)
    this.db.prepare('UPDATE monsterft_meta SET run = ? WHERE id = 1').run(run)
  }

  resetRun(run) {
    util.validate(util.schemas.run, run, 'run', Err.MONSTER_ILLEGAL)
    this.log.trim(-1n)
    this.log.append({ term: 0n, entry: Buffer.alloc(0) })
    this.db.prepare(`UPDATE monsterft_meta SET run = ?, applied_seq = 0,
      applied_entry_hash = ?, applied_local_digest = ?, pending_cmd_seq = NULL,
      repair_state = 0 WHERE id = 1`).run(run, digestEntry(run, 0n, Buffer.alloc(0)), Buffer.alloc(util.CMD_CHK_BYTES))
  }

  install(bytes, run, seq, expectedHash) {
    util.validate(util.schemas.digest, expectedHash, 'DB1 digest', Err.MONSTER_ILLEGAL)
    const next = new SQLiteLog(this.opts)
    const election = { ...this.log.elec }
    try {
      next.open({ image: bytes })
      const installed = Buffer.from(next.db.serialize())
      if (!util.cmdHash(installed).equals(expectedHash)) {
        throw new Err.ErrorWithCode('installed DB1 hash differs', Err.REPAIR_FAILED)
      }
      const meta = sql.readMeta(next.db)
      const marker = next.iter(seq, { iterStepSize: 1 }).next().value
      if (meta.run !== run || meta.applied_seq !== seq || next.seq !== seq ||
          meta.pending_cmd_seq !== null || meta.repair_state !== BigInt(Err.REPAIR_NONE) ||
          !marker || decodeEntry(marker.entry).type !== 'repair_begin') {
        throw new Err.ErrorWithCode('DB1 checkpoint differs', Err.REPAIR_FAILED)
      }
      sql.verifyEntry(next.db, run, seq, meta.applied_entry_hash)
      if (election.term >= next.elec.term) { next.election(election.term, election.votedFor) }
      this.log.close()
      this.log = next
      return { run, seq, digest: expectedHash }
    } catch (err) {
      next.close()
      throw err
    }
  }
}

export { ProtocolStore }
