import type { ChildProcess } from 'node:child_process'
import { EventEmitter } from 'node:events'
import type { URL } from 'node:url'
import type { ErrorWithCode } from './error.js'
import type { Gate } from './gate.js'
import type { EmitterEvents, LocalComponent, MaybePromise } from './types.js'

export interface ChildSpec {
  file: string | URL
  /** Passed after the child role. */
  args?: readonly string[]
}

export interface SupervisorSetup {
  gate: Gate
  children: Record<LocalComponent, ChildSpec>
  ready?: (children: Map<LocalComponent, ChildProcess>) => unknown
  failed?: PromiseLike<unknown>
  /** Synchronous cancellation before children are terminated. */
  stop?: () => void
  cleanup?: () => unknown
}

export interface SupervisorOptions {
  /** Milliseconds; defaults to 100. */
  restartDelay?: number
  /** Milliseconds; defaults to 3,000. */
  startupTimeout?: number
}

export interface SupervisorEvents extends EmitterEvents {
  open: [gate: Gate]
  error: [error: ErrorWithCode]
  close: [value?: undefined]
}

export class Supervisor extends EventEmitter<SupervisorEvents> {
  constructor(setup: () => MaybePromise<SupervisorSetup>, opts?: SupervisorOptions)
  readonly gate: Gate | null
  readonly isStopped: boolean
  restartDelay: number
  startupTimeout: number

  open(): Promise<void>
  /** true requests coordinated Gate closure before terminating children. */
  close(graceful?: boolean): Promise<void>
  drainCmd(): Promise<void>
}
