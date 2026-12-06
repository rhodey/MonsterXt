import type { Buffer } from 'node:buffer'
import { EventEmitter } from 'node:events'
import type { CommandOutcome, DiagnosticEvents, Send } from './types.js'

export interface GateOptions {
  /** Milliseconds; defaults to 10. */
  tickInterval?: number
  /** Milliseconds; defaults to 1,000. */
  localTimeout?: number
  /** Local execution watchdog in milliseconds; defaults to twice Proc's appendTimeout. */
  applyTimeout?: number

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
}

export interface GateEvents extends DiagnosticEvents {
  change: [status: ChangeEvent]
  commit: [seq: bigint]
  cmd: [event: CmdEvent]
  sync: [event: SyncEvent]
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
  memberNonce: string | null
  nodes: string[]
  readonly isOpen: boolean
  tickInterval: number
  localTimeout: number
  /** Null until startup resolves the inherited timeout, unless explicitly configured. */
  applyTimeout: number | null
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
  appendBatch(items: readonly Buffer[]): Promise<[run: string, seq: bigint, outcomes: CommandOutcome[]]>
  /** Wait until this member is the leader or knows a leader. */
  awaitLeader(): Promise<void>
  awaitEvent<K extends keyof GateEvents>(
    type: K,
    matches?: (value: GateEvents[K][0]) => unknown,
  ): Promise<GateEvents[K][0]>
}
