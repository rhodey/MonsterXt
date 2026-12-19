import * as Err from '../error.js'
import * as util from '../util.js'

// Capture runs after the marker's input commits and before the next input.
class RepairDb1 {
  constructor(proc) {
    this.proc = proc
    this.active = null
  }

  pin(run, seq) {
    if (this.active?.run === run && this.active.seq === seq) { return this.info() }
    this.close()
    const meta = this.proc.store.load()
    if (meta.run !== run || meta.applied_seq !== seq) {
      throw new Err.ErrorWithCode('DB1 repair checkpoint differs', Err.MONSTER_ILLEGAL)
    }
    const image = util.asBuffer(this.proc.store.db.serialize())
    const pageSize = Number(this.proc.store.db.prepare('PRAGMA page_size').get().page_size)
    this.active = { run, seq, image, pageSize, pageCount: image.length / pageSize,
      digest: util.cmdHash(image), next: 1, last: null }
    return this.info()
  }

  info() {
    const state = this.active
    return { pageSize: state.pageSize, pageCount: state.pageCount,
      byteLength: state.image.length, digest: state.digest }
  }

  read(start, count) {
    const state = this.active
    if (!state) {
      throw new Err.ErrorWithCode('DB1 repair snapshot is unavailable', Err.REPAIR_FAILED)
    }
    if (!Number.isInteger(start) || !Number.isInteger(count) || count < 1 ||
        start < 1 || start + count - 1 > state.pageCount) {
      throw new Err.ErrorWithCode('DB1 repair page range is illegal', Err.RPC_ILLEGAL)
    }
    if (state.last?.start === start && state.last.count === count) { return state.last.result }
    if (start !== state.next) {
      throw new Err.ErrorWithCode('DB1 repair stream is out of order', Err.RPC_ILLEGAL)
    }
    const pages = []
    for (let page = start; page < start + count; page++) {
      pages.push(state.image.subarray((page - 1) * state.pageSize, page * state.pageSize))
    }
    state.next += count
    const result = { start, pages, pageCount: state.pageCount }
    if (state.next > state.pageCount) { result.digest = state.digest }
    state.last = { start, count, result }
    return result
  }

  release(run, seq) {
    if (this.active?.run === run && this.active.seq === seq) { this.close() }
  }

  close() {
    this.active = null
  }
}

export { RepairDb1 }
