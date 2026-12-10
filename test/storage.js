import test from 'tape'
import { pack } from 'msgpackr'
import { ProtocolStore } from '../src/storage.js'
import { RepairDb1 } from '../src/repair/repair-db1.js'
import { digestEntry } from '../src/utilm.js'
import { hash, CMD_CHK_BYTES } from '../src/util.js'
import * as Err from '../src/error.js'

const run = '0123456789abcdef'

function checkpoint(t) {
  const store = new ProtocolStore()
  store.open()
  t.teardown(() => store.close())
  store.db.exec('BEGIN')
  store.log.election(3n, 'a')
  store.resetRun(run)
  const marker = pack({ type: 'repair_begin', target: 'c', repairNonce: 'c'.repeat(16) })
  store.log.append({ term: 3n, entry: marker })
  store.db.prepare('UPDATE monsterft_meta SET applied_seq=1, applied_entry_hash=? WHERE id=1')
    .run(digestEntry(run, 1n, marker))
  store.db.exec('COMMIT')
  return store
}

test('in-memory startup retains election state and starts fresh after close', (t) => {
  const store = checkpoint(t)
  t.equal(store.db.prepare('PRAGMA main.locking_mode').get().locking_mode, 'exclusive')
  t.equal(store.log.seq, 1n)
  t.equal(store.load().applied_seq, 1n)
  t.equal(store.load().run, run)
  t.deepEqual(store.log.elec, { term: 3n, votedFor: 'a' })
  store.close()
  store.open()
  t.equal(store.log.seq, -1n)
  t.equal(store.load().applied_seq, -1n)
  t.equal(store.load().run, null)
  t.deepEqual(store.log.elec, { term: 0n, votedFor: null })
  t.end()
})

test('DB1 donation retains its checkpoint while the main log advances and prunes', (t) => {
  const store = checkpoint(t)
  const donor = new RepairDb1({ store })
  t.teardown(() => donor.close())
  const info = donor.pin(run, 1n)
  t.ok(info.pageCount > 1)
  t.equal(info.byteLength, info.pageSize * info.pageCount)
  store.db.exec('BEGIN')
  store.log.append({ term: 3n, entry: pack({ type: 'cmd', items: [Buffer.from('later')] }) })
  store.db.prepare('DELETE FROM raft_log WHERE seq < 2').run()
  store.log.readHead()
  store.db.exec('COMMIT')
  t.equal(store.log.begin, 2n)
  t.equal(store.log.seq, 2n)
  const groups = []
  let last
  for (let start = 1; start <= info.pageCount; start++) {
    last = donor.read(start, 1)
    groups.push(...last.pages)
    t.equal(donor.read(start, 1), last, 'repeating last read reuses its result')
  }
  const bytes = Buffer.concat(groups)
  t.deepEqual(hash(bytes).subarray(0, CMD_CHK_BYTES), info.digest)
  t.deepEqual(last.digest, info.digest)
  const target = new ProtocolStore()
  target.open()
  t.teardown(() => target.close())
  target.log.election(4n, 'b')
  const result = target.install(bytes, run, 1n, last.digest)
  t.deepEqual(result, { run, seq: 1n, digest: info.digest })
  t.equal(target.log.seq, 1n)
  t.equal(target.load().applied_seq, 1n)
  t.deepEqual(target.log.elec, { term: 4n, votedFor: 'b' }, 'repair retains newer local election state')
  t.equal(target.db.prepare('PRAGMA integrity_check').get().integrity_check, 'ok')
  t.equal(target.db.prepare('PRAGMA main.locking_mode').get().locking_mode, 'exclusive',
    'repair installation retains exclusive access')
  target.db.exec('BEGIN')
  const next = pack({ type: 'cmd', items: [Buffer.from('catch-up')] })
  target.log.append({ term: 4n, entry: next })
  target.db.exec('COMMIT')
  t.deepEqual(target.log.iter(2n).next().value.entry, next, 'the restored log accepts catch-up writes')
  const committed = Buffer.from(target.db.serialize())
  target.db.exec('BEGIN; DELETE FROM raft_log; ROLLBACK')
  t.deepEqual(Buffer.from(target.db.serialize()), committed, 'rollback restores the committed page image')
  t.deepEqual(hash(donor.active.image).subarray(0, CMD_CHK_BYTES), info.digest, 'target writes leave the donor checkpoint unchanged')
  donor.release(run, 2n)
  t.ok(donor.active, 'unrelated release preserves the checkpoint')
  donor.release(run, 1n)
  t.equal(donor.active, null)
  t.end()
})

test('failed DB1 install preserves the target and verifies the whole image', (t) => {
  const source = checkpoint(t)
  const bytes = Buffer.from(source.db.serialize())
  const digest = hash(bytes).subarray(0, CMD_CHK_BYTES)
  const target = new ProtocolStore()
  target.open()
  t.teardown(() => target.close())
  target.log.election(7n, 'c')
  const corrupt = Buffer.from(bytes)
  corrupt[corrupt.length - 1] ^= 1
  t.throws(() => target.install(corrupt, run, 1n, digest), (err) => err.code === Err.REPAIR_FAILED)
  t.equal(target.load().run, null)
  t.deepEqual(target.log.elec, { term: 7n, votedFor: 'c' })
  t.throws(() => target.install(bytes, run, 2n, digest), (err) => err.code === Err.REPAIR_FAILED)
  t.equal(target.log.seq, -1n)
  const fenced = checkpoint(t)
  fenced.db.prepare('UPDATE monsterft_meta SET repair_state = ? WHERE id = 1').run(Err.REPAIR_OUTSIDE)
  const fencedBytes = Buffer.from(fenced.db.serialize())
  t.throws(() => target.install(fencedBytes, run, 1n, hash(fencedBytes).subarray(0, CMD_CHK_BYTES)),
    (err) => err.code === Err.REPAIR_FAILED, 'install rejects a fenced donor checkpoint')
  t.equal(target.log.seq, -1n)
  target.install(bytes, run, 1n, digest)
  t.equal(target.log.seq, 1n)
  t.end()
})

test('DB1 installation binds the applied entry to its run and sequence', (t) => {
  const source = checkpoint(t)
  const entry = source.log.iter(1n).next().value.entry
  const target = new ProtocolStore()
  target.open()
  t.teardown(() => target.close())
  target.log.election(7n, 'c')

  for (const [wrongRun, wrongSeq, label] of [
    ['f'.repeat(32), 1n, 'another run'],
    [run, 0n, 'another sequence'],
  ]) {
    source.db.prepare('UPDATE monsterft_meta SET applied_entry_hash = ? WHERE id = 1')
      .run(digestEntry(wrongRun, wrongSeq, entry))
    const bytes = Buffer.from(source.db.serialize())
    t.throws(() => target.install(bytes, run, 1n, hash(bytes).subarray(0, CMD_CHK_BYTES)),
      (err) => err.code === Err.MONSTER_CORRUPT,
      `a matching image hash cannot validate an entry receipt from ${label}`)
    t.equal(target.log.seq, -1n, 'rejected installation preserves the target')
    t.deepEqual(target.log.elec, { term: 7n, votedFor: 'c' })
  }

  source.db.prepare('UPDATE monsterft_meta SET applied_entry_hash = ? WHERE id = 1')
    .run(digestEntry(run, 1n, entry))
  const bytes = Buffer.from(source.db.serialize())
  target.install(bytes, run, 1n, hash(bytes).subarray(0, CMD_CHK_BYTES))
  t.equal(target.log.seq, 1n, 'the correct run and sequence install successfully')
  t.deepEqual(target.log.elec, { term: 7n, votedFor: 'c' },
    'entry verification is independent of the newer local election term')
  t.end()
})

test('DB1 reader rejects an out-of-order group and retries the last group', (t) => {
  const store = checkpoint(t)
  const reader = new RepairDb1({ store })
  t.teardown(() => reader.close())
  reader.pin(run, 1n)
  t.throws(() => reader.read(2, 1), (err) => err.code === Err.RPC_ILLEGAL)
  const first = reader.read(1, 1)
  t.equal(reader.read(1, 1), first)
  t.throws(() => reader.read(0, 1), (err) => err.code === Err.RPC_ILLEGAL)
  reader.close()
  t.throws(() => reader.read(1, 1), (err) => err.code === Err.REPAIR_FAILED)
  t.end()
})
