import type { Buffer } from 'node:buffer'
import { EventEmitter } from 'node:events'
import type { DiagnosticEvents, Send } from './types.js'

export interface GateOptions {
  /** Milliseconds; defaults to 10. */
  tickInterval?: number
  /** Milliseconds; defaults to 1,000. */
  localTimeout?: number
  /** Local execution watchdog in milliseconds; defaults to twice Proc's appendTimeout. */
  applyTimeout?: number
  /** Pending message queue bound; defaults to 1,024. */
  mailboxCapacity?: number
  /** Maximum buffered samples at the leader; defaults to 1,024. Set both to 0 to disable. */
  maxSamples?: number
  /** Maximum total buffered sample payload bytes at the leader; defaults to 16 MiB. */
  maxSampleBytes?: number
  /** Steady-state follower clock sync interval in milliseconds; defaults to 500. Set both to 0 to disable. */
  clockSyncInterval?: number

}

export interface ChangeEvent {
  state: 'follower' | 'candidate' | 'leader'
  leader: string | null
  term: bigint
  seq: bigint
  commitSeq: bigint
  followers: string[]
  run: string | null
}

export interface CmdEvent {
  type: 'cmd'
  cmdSeq: bigint
  /** Application items in the CMD; zero denotes an internal command. */
  cmdCount: number
}

export interface SyncEvent {
  type: 'sync'
  cmdSeq: bigint
  syncSeq: bigint
  quorum: boolean
  agree: string[]
  disagree: string[]
  /** Verified command output Buffers when quorum agrees with this node; null otherwise. */
  values: Buffer[] | null
}

export interface GateEvents extends DiagnosticEvents {
  change: [status: ChangeEvent]
  commit: [seq: bigint]
  cmd: [event: CmdEvent]
  sync: [event: SyncEvent]
  clock: [run: string]
}

/** Commands and successful results are application-encoded Buffers. */
export class Gate extends EventEmitter<GateEvents> {
  constructor(
    id: string,
    nodes: readonly string[],
    send: Send,
    localSend: Send,
    opts?: GateOptions | (() => GateOptions),
  )
  id: string
  nodes: string[]
  readonly isOpen: boolean
  tickInterval: number
  localTimeout: number
  /** Null until startup resolves the inherited timeout, unless explicitly configured. */
  applyTimeout: number | null
  maxSamples: number
  maxSampleBytes: number
  clockSyncInterval: number
  tickCount: bigint
  timems: number
  state: ChangeEvent['state']
  leader: string | null
  term: bigint
  seq: bigint
  commitSeq: bigint
  followers: string[]
  run: string | null

  open(): Promise<void>
  close(): Promise<void>
  stop(): void
  drainCmd(): Promise<void>
  /** Supply the sending role for a local reply. Omit it or pass null for a remote frame. */
  onReceive(frame: Buffer, from?: string | null): void
  /** Submission transfers Buffer ownership, including after a timeout. */
  append(data: Buffer): Promise<[run: string, seq: bigint, value: Buffer]>
  /** Submission transfers ownership of the array and its Buffers, including after a timeout. */
  appendBatch(items: readonly Buffer[]): Promise<[run: string, seq: bigint, values: Buffer[]]>
  /** Run-relative monotonic time in nanoseconds, or null until synced to an active run. */
  now(): bigint | null
  /** Timestamp a sample and queue locally (leader) or forward to the leader (follower). */
  sample(data: Buffer): bigint | null
  /** Drain leader-buffered samples sorted by timestamp, or null when not leader. */
  samples(): [run: string, entries: Array<[from: string, timestamp: bigint, data: Buffer]>] | null
  /** Wait until this member is the leader or knows a leader. */
  awaitLeader(): Promise<void>
  awaitEvent<K extends keyof GateEvents>(
    type: K,
    matches?: (value: GateEvents[K][0]) => unknown,
  ): Promise<GateEvents[K][0]>
}
