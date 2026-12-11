import type { Buffer } from 'node:buffer'
import { EventEmitter } from 'node:events'
import type { DiagnosticEvents, MaybePromise, Send } from './types.js'

export interface Guest {
  init(): void
  /** Called with the CMD sequence and zero-based item position. The returned bytes belong to Apply. */
  step(input: Buffer, seq: bigint, idx: number): MaybePromise<Buffer>
  snapshot(): Buffer
  memorySize?(): number
  swap(image: Buffer): void
}

export type GuestFactory = () => Guest

export interface ApplyOptions {
  /** Required with a guest factory, as a 16-byte module digest. */
  moduleHash?: Buffer
}

export function createReactor(module: WebAssembly.Module): Guest

export class MonsterApply extends EventEmitter<DiagnosticEvents> {
  constructor(id: string, localSend: Send, wasm: Buffer | GuestFactory, opts?: ApplyOptions)
  id: string
  tickCount: bigint
  moduleHash: Buffer
  guest: Guest | null
  readonly isOpen: boolean
  onReceive(frame: Buffer, from: string): Promise<void>
  close(): Promise<void>
}

