import * as Err from './error.js'
import * as util from './util.js'
import * as utilr from './repair/utilr.js'
import * as utilm from './utilm.js'
import { Random } from './random.js'
import { RepairEngine } from './repair/repair-engine.js'

const illegal = message => new Err.ErrorWithCode(message, Err.MONSTER_ILLEGAL)

class ProcStartup {
  constructor(proc, opts) {
    this.proc = proc
    this.opts = util.normalizeRaftOptions(opts)
    this.repairSettings = utilr.normalizeRepairOptions(opts)
    this.seed = null
    this.step = 'hello'
  }

  receive(parsed) {
    const { message } = parsed
    const proc = this.proc
    if (message.type === 'hello') {
      if (this.step !== 'hello') { throw illegal('Proc received hello after startup') }
      this.seed = message.seed
      proc._ack(message, {
        appendTimeout: this.opts.appendTimeout,
        repair: this.repairSettings,
        clockSyncInterval: this.opts.clockSyncInterval,
      })
      return
    }
    if (this.seed === null) { throw illegal('Proc has not received hello') }
    if (message.type === 'open' && this.step === 'hello') {
      proc.random = new Random(this.seed)
      proc.store.open()
      this.step = 'opened'
      proc._ack(message)
    } else if (utilm.isInputType(message.type) && this.step === 'opened') {
      if (message.type !== 'start') { throw illegal('Proc runtime has not started') }
      proc.engine = new RepairEngine(proc, this.opts)
      proc._input(message, parsed)
    } else { throw illegal('Proc startup step is illegal') }
  }
}

export { ProcStartup }
