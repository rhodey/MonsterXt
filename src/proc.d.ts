import type { Buffer } from 'node:buffer'
import { EventEmitter } from 'node:events'
import type { DatabaseSync } from 'node:sqlite'
import type { DiagnosticEvents, ProcRole, Send } from './types.js'

export interface ProcOptions {
  /** Milliseconds; defaults to 1,000. */
  localTimeout?: number
  /** Milliseconds; defaults to 100. */
  electionTimeout?: number
  /** Total public append deadline in milliseconds; also bounds Raft appends and defaults to 300. */
  appendTimeout?: number
  quorum?: number
  /** Maximum entries per replication request; defaults to 1,024. */
  rpcMax?: number
  /** Replication byte budget; defaults to 32 MiB. */
  rpcMaxBytes?: number
  /** Retained entries after pruning; defaults to 1,000. Zero disables retention and ignores keepTrigger. */
  keepTarget?: number
  /** Prune at this entry count; defaults to 1,500. Must exceed an enabled keepTarget, which must be >= 2. */
  keepTrigger?: number
  /** Pages per DB1 transfer group and 4096-byte RAM transfer units; defaults to 256. */
  repairPages?: number
  /** Total milliseconds per repair attempt; defaults to 10,000. Retries do not extend this deadline. */
  repairTimeout?: number
  /** Steady-state follower clock sync interval in milliseconds; defaults to 500. Set to 0 to disable clock and sampling. */
  clockSyncInterval?: number
}

export class MonsterProc extends EventEmitter<DiagnosticEvents> {
  constructor(
    role: ProcRole,
    id: string,
    nodes: readonly string[],
    localSend: Send,
    opts?: ProcOptions | (() => ProcOptions),
  )
  role: ProcRole
  id: string
  nodes: string[]
  localTimeout: number
  tickCount: bigint
  readonly isOpen: boolean
  readonly db: DatabaseSync | null

  onReceive(frame: Buffer, from: string): void
  close(): void
}
