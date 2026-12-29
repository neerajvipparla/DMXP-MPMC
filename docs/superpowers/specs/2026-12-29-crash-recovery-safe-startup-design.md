# Crash recovery, safe startup and known-issue fixes

**Status:** approved 2026-12-29; at-least-once delivery and platform tuning added on approval
**Date:** 2026-12-29
**Covers:** DMXP-MPMC (from `add/tui`) and stable-fragmented-buffer, "sfb" (from `add/benchmarking`)

## 1. Why

The send/receive path works, but one crashed process can jam a channel for
everyone, and two processes starting together can destroy each other's data.
Companies can't depend on the queue until that is fixed. The fixes change the
shared-memory layout, so they come before new features and before adoption.

### Goals

1. If any process is killed at any instant, the others keep working without a restart.
2. Any number of processes can start at once, in any order, without damage.
3. Every message is delivered, or its loss is counted or reported. Nothing is lost silently.
4. Every bug in section 2 is fixed and has a regression test.
5. The normal send/receive path stays lock-free, makes no added system calls, and is at most 10% slower.

### Non-goals

- The dual-ring queue (issue #4). It starts after this work.
- Messaging between machines, or data surviving a reboot.
- Protection from a *malicious* process running as the same user. We protect against faulty ones.
- Exactly-once delivery. The queue can't know whether a crashed consumer finished its work.
- Recovering from a thread that is forcibly killed inside a process that stays alive.

### What would make this a failure

- Recovering a slot whose owner is alive. That corrupts data, which is worse than a stall.
- Requiring a background daemon.

## 2. Problems to fix

Evidence: **T** = reproduced in a test, **R** = found by reading the code.

| # | Problem | Evidence | Fixed in |
|---|---|---|---|
| 1 | macOS: region creation fails for page-aligned sizes, because `mmap` maps `size + 127` | T | 5.1 |
| 2 | macOS: a blocked consumer is never woken by another process (wrong `ulock` operation) | T | 5.2 |
| 3 | Missed wakeup: `wait_for_data` reads the signal *after* finding the queue empty | R | 5.2 |
| 4 | `peek()` returns a bogus message when empty and hangs when one is ready | T | 5.3 |
| 5 | A message over ~32 MB panics after claiming its slot and jams the channel | T | 5.4 |
| 6 | C API: if the caller's buffer is too small, the message is consumed and lost | R | 5.5 |
| 7 | Lengths read from shared memory aren't checked before copying | R | 5.6 |
| 8 | An unreadable large message is returned as an empty one, with no error | R | 5.6 |
| 9 | Large messages unread for 30 s are deleted | R | 8 |
| 10 | A producer killed mid-send blocks all consumers | R | 7 |
| 11 | A consumer killed mid-read eventually blocks all producers | R | 7 |
| 12 | Producer death isn't visible to other processes | R | 7.5 |
| 13 | A failed attach recreates the region under its live users | R | 6 |
| 14 | A process can attach to a half-initialised region | R | 6 |
| 15 | The channel-creation lock works only within one process | R | 6.3 |
| 16 | `remove_channel` frees memory that others may still be using | R | 6.3 |
| 17 | All apps under one user share a single fixed region | R | 6.4 |
| 18 | A full `/dev/shm` kills the process (SIGBUS) instead of returning an error | R | 6.5 |
| 19 | sfb: a chunk can be freed while a writer is still copying into it | R | 8.1 |
| 20 | sfb: a shard can be pointed at a missing chunk, and its appends then keep failing | R | 8.1 |
| 21 | sfb: the `prefetch_threshold` setting is ignored in shared mode | R | 8.4 |
| 22 | sfb: the creator process deletes the store for everyone when it drops it | R | 8.4 |
| 23 | The dashboard's store panel only counts its own process | R | 10 |
| 24 | Two macOS tests assert that macOS is unsupported | T | 5.1 |

## 3. Approaches considered

### How do we know a process is dead?

| Approach | Trade-off |
|---|---|
| **A. Kernel-held file locks (chosen)** | Each process holds a lock on its own small file, and the kernel releases it on any kind of death. No false alarms: a paused or slow process still holds its lock. A frozen process therefore isn't recovered, only reported. |
| B. Heartbeats with a timeout | Simple, but a process paused in a debugger or starved of CPU looks dead. Recovering its slot would corrupt data. |
| C. A supervisor daemon | One clear owner, but users must deploy and monitor it, and it becomes a new point of failure. |

A plain PID check was dropped: PIDs get reused, and containers sharing `/dev/shm`
can have different PID namespaces.

### How do we know which slots a dead process held?

| Approach | Trade-off |
|---|---|
| **A. Announce before claiming (chosen)** | A thread writes the position it wants, then claims it. No crash window. Costs a few writes to the thread's own cache line. |
| B. Write the owner into the slot after claiming | Slightly cheaper, but a crash between the claim and the write leaves a slot with no known owner. |

### What happens to large messages when an ack never arrives?

| Approach | Trade-off |
|---|---|
| **A. Never expire; reclaim only what nothing refers to (chosen)** | No unread message is deleted. Needs an occasional background scan. |
| B. Keep the 30 s expiry but report an error | Little work, but slow consumers still lose data. |

## 4. Decisions

- **D1. Delivery mode is chosen per channel, at creation.** *At most once* (default): a consumer
  that crashes mid-read loses that message, and the loss is counted. *At least once*: the message
  stays until the consumer acknowledges it, and is redelivered if the consumer dies (7.7).
- **D2. Unread large messages never expire.** When the store reaches its limit,
  `send` returns an error, so slow consumers slow producers down instead of losing data.
- **D3. A blocked consumer gets a `Disconnected` error** when the channel is empty and
  has had no live producer for 5 seconds. The grace period is configurable, and `None`
  means wait forever. Non-blocking and timed receives report "no message", not an error.
- **D4. Messages survive a full restart.** If every process exits, the next one attaches
  to the existing region and its unread messages. Starting empty takes an explicit `reset`.
- **D5. Layout version 2 is a clean break.** Old and new versions refuse to share a region.

## 5. Fixes that need no layout change

These ship first and are useful on their own.

**5.1 macOS mapping.** Map exactly `size` bytes; `mmap` already returns page-aligned
memory, so the extra 127 bytes do nothing. Apply to Linux as well. Replace the two outdated
tests with real macOS create/attach tests.

**5.2 Waking consumers.**
- macOS: use `UL_COMPARE_AND_WAIT_SHARED` (3) for both wait and wake. Tested across two
  processes: operation 1 timed out 3 of 3 times, operation 3 woke 3 of 3 times.
- Read the signal value *before* checking the queue, then sleep only if it hasn't changed.
- Sleep for at most 100 ms at a time, so stall checks (7.3) still run.
- A batch wakes up to as many consumers as it has messages.
- Timed receives wait on the signal too, instead of sleeping in 10 ms steps.

**5.3 `peek()`.** Use the same readiness test as `dequeue` (`sequence == head + 1`). Copy the
message, then check that `head` and `sequence` are unchanged; if either changed, retry.
In the C API, a negative peek timeout blocks, as its comment already says.

**5.4 Store first, claim second.** `send` and `send_batch` write large payloads to sfb
*before* claiming a slot:

```
check size  →  ring looks full? return Full  →  store payload  →  claim slot  →  write handle  →  publish
```

If storing fails, nothing was claimed and the caller gets an error. If the claim fails,
the stored payload is acknowledged so it can be freed. After a claim, only memory
copies remain, so nothing can fail or panic.

**5.5 C API buffer too small.** Keep the received message in the consumer handle, return
the needed size, and deliver it on the next call. Add these codes without changing existing ones:

| Code | Meaning |
|---|---|
| -8 | Message too large |
| -9 | Message data corrupt or missing |
| -10 | Disconnected |
| -11 | Incompatible layout version |
| -12 | Out of shared memory or process/thread entries |

Add `dmxp_last_error()` for the text, since the constructors only return null.

**5.6 Validate what we read.** An inline `payload_len` over 1,024 is corrupt: release the
slot, count it and return `InvalidData`. Missing overflow data does the same instead of
returning an empty message. Check that a chunk file is as large as expected before mapping it.
One bad message must not stop the consumer; its next `receive` continues normally.

## 6. Safe startup

### 6.1 Files

| File | Purpose |
|---|---|
| Region and sfb shared memory | As today |
| `admin.lock` | Held briefly for startup, channel changes and recovery |
| `lease.0` … `lease.127` | One per process, locked for as long as it lives |

Lock files live in `/dev/shm/<region>.locks/` on Linux and
`~/Library/Application Support/dmxp/<region>/` on macOS, where `/tmp` is cleaned
periodically. All use `flock` and close-on-exec. Lock files are never deleted while a
region exists. A registry entry records its lease file's identity (inode). If the file is
missing or different, the owner's state is **unknown** and nothing is recovered.

Tested on macOS: the lock reads as held while its owner runs and while it is frozen
(`SIGSTOP`), and is free after `kill -9`. Linux must pass the same test in phase 1.

### 6.2 Opening a region

There is one entry point, `Region::open`, and it runs under `admin.lock`:

| What it finds | What it does |
|---|---|
| No region | Create it, initialise it, then mark it `READY` last |
| `READY`, same version | Attach, then recover anything left by dead processes |
| Not `READY` | The creator died during setup, and nobody can have attached: recreate it |
| Different version or bad magic | Return `Incompatible`. Never modify it |
| Any other error | Return it. **Never fall back to creating** |

- The requested buffer size applies only on creation. Attaching uses the region's real size.
- The sfb store is opened under the same lock. Both headers carry the same random region ID,
  so a stale store can't be paired with a new region.
- Each process keeps one shared `Region` object per name. It replaces the global `PROCESS_SFU`
  and the repeated 128 MB mappings.
- `Region::reset(name)` is the only operation that destroys data. It refuses while any process
  is attached, unless forced.
- v1 regions have no process registry, so we can't tell whether they're in use. The error
  tells the user to stop old processes and run `reset`.

### 6.3 Creating and removing channels

Both run under `admin.lock`. A channel has a state: `FREE → INITIALISING → ACTIVE`. `ACTIVE` is
written last, and other processes ignore anything else. A channel left `INITIALISING` by a
crash is reset by the next process to take the lock.

`remove_channel` returns `Busy` while any live process has that channel open.

### 6.4 Separate regions

Add `ChannelBuilder::with_region("orders")`, the `DMXP_REGION` environment variable, and C
constructors that take a region name. The default region keeps today's names. Other regions use
a short hash in file names, because macOS limits shared-memory names to 31 characters (tested).
The readable name is stored in the header.

### 6.5 Reserve memory up front

On Linux, use `posix_fallocate` for regions and chunks, so a full `/dev/shm` returns an error
instead of killing the process later. This matters in Docker, where `/dev/shm` defaults to
64 MB and our default region is 128 MB.

## 7. Crash recovery

### 7.1 New shared tables

They sit after the existing channel table. `Slot` (1,088 bytes) and `ChannelEntry` (384 bytes)
keep their sizes and offsets.

```
[GlobalHeader]        98,432 B   existing; state, region ID and counters use reserved space
[Process table]       128 × 128 B = 16 KB
[Thread claim table]  1,024 × 128 B = 128 KB
[Channel bands …]
```

- **Process entry:** incarnation number, lease file identity, PID (for display only), and
  two 256-bit maps of the channels it has open for producing and consuming.
- **Claim cell:** owning process and incarnation, operation number, and the claim: kind (idle /
  storing / producing / consuming), channel, start position, count. The claim is packed into one
  64-bit word. The operation number goes up once per send or receive.

Each thread gets a cell on first use and returns it on exit. If a table is full, the caller
gets an error. Table sizes are constants stored in the header.

### 7.2 Announce, claim, publish

```
write cell { producing, channel, position, count }     ← own cache line
CAS tail: position → position + count                  ← the claim, as today
write slots, publish sequence numbers                  ← as today
set cell idle
```

A large message starts by setting the cell to `storing` before it writes to sfb, then moves to
`producing` within the same operation. Consumers do the same as producers, but with `head`. If the CAS fails, the cell is rewritten for the new position.

**The recovery rule:** a claimed but unfinished slot is abandoned only if *no live process's
cell covers it*.

Why it's safe:
1. The winner announced its position before claiming it, so anyone who sees the claim also
   sees the announcement.
2. The announcement stays until the slot is published.
3. So if no live cell covers the slot, its owner is dead or has just finished. Re-reading
   the sequence number tells those apart.

**A claim is one atomic word**, so it is never seen half-written, and a frozen process protects
only the slots that it announced. (An earlier design had a version number that was odd during a
change, and an odd version protected every slot. A process frozen at that moment stopped the
recovery of all channels, even ones it had never opened.)

The word holds the kind (3 bits), the channel (8), log2 of the count rounded up (5) and the low 48
bits of the position. What this loses can only protect too much. The extra slots of a rounded count
are free again when the announcing send finishes, and that never waits for another slot.

The operation number is stored before the claim. A checker reads the claim first, so the number it
gets is that of the claim or, if that operation has finished, a later one.

### 7.3 When recovery runs

Never on the normal path. Only when:
- a consumer sees that the next slot is claimed but unpublished for more than 10 ms;
- a producer sees that the ring is full because a consumer hasn't released a slot for more than 10 ms;
- a process opens the region;
- the application calls `region.recover()`.

### 7.4 What recovery does

Under `admin.lock`, for the stuck position:

1. Read the slot's sequence. If it has moved on, stop.
2. Read every claim cell. If a live or unknown owner covers the position, stop. An owner is
   live if its incarnation matches and its lease is held.
3. Re-read the sequence. If it has moved on, stop.
4. Repair the slot:
   - **Dead producer:** publish an "abandoned" marker. Consumers skip it.
   - **Dead consumer:** release the slot to producers and add one to `lost_messages`.
5. Free the dead process's cells and table entry.

If the recovering process dies partway, the kernel releases the lock and the next one repeats
the same steps safely.

A slot held by a live but frozen process is never taken. `region.health()` reports which PID
is holding it and for how long.

### 7.5 Detecting that producers are gone

A blocked consumer wakes every 100 ms. If the channel is empty, it checks the leases of
processes that have the channel open for producing, and applies decision D3. This replaces the
`keep_alive` / `producer_alive` flags, which never connected the two sides.

### 7.6 After `fork()`

A forked child inherits its parent's lease, which would hide the parent's death. A fork handler
closes the inherited lease in the child (closing doesn't release the parent's lock; tested on
macOS) and marks existing handles unusable there. The child must open its own. This matters for
Python's `multiprocessing`.

### 7.7 At-least-once channels

The promise: once `send` returns success, the message is delivered at least once even if any
producer or consumer process crashes. It doesn't cover reboots or an explicit reset.
Duplicates and reordering are possible.

**API**
- `ChannelBuilder::with_delivery(DeliveryMode::AtLeastOnce)`, stored in the channel entry.
  Asking for a mode that differs from the existing channel's is an error.
- `consumer.receive_delivery()` (plus timed and blocking forms) returns a `Delivery`: message,
  metadata, attempt number, `ack()`, `nack()`. Dropping it without `ack()` is a `nack()`.
- Plain `receive()` on such a channel returns an error, so the promise can't be weakened by accident.
- C API: `dmxp_consumer_receive_delivery` returns a delivery token for `dmxp_ack` / `dmxp_nack`.

**Mechanism.** `Slot` has 16 spare bytes at offset 1,072:

| Offset | Field | Meaning |
|---|---|---|
| 1,072 | `owner: AtomicU64` | Process index and incarnation of the holder |
| 1,080 | `delivery: AtomicU64` | State (none / held / retry / done), attempts, token |

1. A consumer claims `head` as usual, records itself as owner and sets `held` while its claim cell
   still covers the slot, then goes idle. The slot is **not** released.
2. `ack` moves `held(token)` → `done`, acknowledges any sfb payload, then releases the slot. A stale
   token is rejected.
3. `nack`, or recovery finding the owner dead, moves `held` → `retry` and raises the channel's
   `retry_pending` hint. Consumers check that hint before `head`, and claim a `retry` slot with a CAS.
4. Recovery treats a slot as abandoned only if no live cell covers it **and** its recorded owner is
   dead. A dead owner in `done` just has the release completed. Recovery recomputes `retry_pending`.

**Limits**
- `max_attempts` (default 5) applies only if a dead-letter channel is configured; the message then
  moves there. Without one, it is retried forever. If the dead-letter channel is full, it stays put.
- An optional `ack_timeout` (off by default) redelivers messages held by a live but stuck consumer.
  The late `ack` is rejected by its token.
- Dead holders are looked for by the region's maintenance thread (every 500 ms), not only when the
  ring fills.

**Message IDs** become unique within a region: a 32-bit producer number from a shared counter and a
32-bit sequence. A producer takes a new number before its sequence wraps.

## 8. Large-message store (sfb layout v4)

**8.1 Chunk accounting.** Pack bytes used, entry count and a "sealed" bit into one 64-bit atomic,
so reserving space and counting the entry happen together. A chunk can then no longer look fully
read while a writer is still copying (#19). Once a shard moves on from a chunk, the chunk is
sealed and never reopened. A chunk is usable only after it is marked ready. If a shard's chunk is
sealed, missing or not ready, the writer moves to a new one instead of failing (#20).

**8.2 No expiry for DMXP.** `default_ttl_ms` becomes optional, and DMXP turns it off. Fully read
chunks are still freed as today.

**8.3 Reclaiming leftovers.** A crash can leave payloads that nobody will ever acknowledge.
About every 30 seconds, for sealed chunks older than 30 seconds that still have unread entries,
one process does this under `admin.lock`:

1. Note the operation number of every live claim cell that is busy.
2. Wait until each of those *operations* has finished or its owner has died. Moving from `storing`
   to `producing` doesn't count as finished. Don't block; continue on a later pass.
3. Scan all channels for handles that point into the chunk, in every published slot that hasn't been
   released. That includes slots a consumer has claimed but is still copying from.
4. If there are none, free the chunk.

After step 2, every payload in a sealed chunk is either referenced from a ring, already read, or
orphaned. Consumers must keep copying the payload *before* releasing the slot, as they do today. A `storing` cell covers a payload that is stored but not yet in a ring, so it can't be
missed. sfb provides "list old chunks" and "free this chunk"; DMXP does the scan, so sfb needs to
know nothing about queues.

**8.4 Other changes.**
- `prefetch_threshold` comes from `Config` on both create and attach.
- Prefetching moves to the background thread, so a sender rarely waits for a new chunk.
- `create` fails if the store exists. Deleting on drop becomes opt-in, and DMXP doesn't use it.
- DMXP sets a store size limit (`max_chunks`): default 32 chunks, or 1 GB, configurable.

**8.5 The size limit counts live chunks.** Chunk IDs only ever go up, so today's `max_chunks` check
against the highest ID would block forever once that many chunks had *ever* existed. The limit must
count chunks that exist now, and must correct itself after a crash.

**8.6 Interface for DMXP.** Old constructors remain as wrappers.

```rust
pub struct SharedOptions { pub max_chunks: Option<u32>, pub store_id: u64, pub unlink_on_drop: bool }
PinnedBlobStore::create_shared(Config, namespace, chunk_size, SharedOptions) -> Result<Self> // AlreadyExists
PinnedBlobStore::open_shared(Config, namespace, SharedOptions) -> Result<Self> // NotFound | IncompatibleVersion | StoreIdMismatch
store.max_payload() -> usize
store.shared_stats() -> SharedStats   // read from shared memory, so it covers all processes
store.stale_chunks(min_age_ms) -> Vec<ChunkRef>   // sealed, with unacknowledged entries
store.free_chunk(ChunkRef) -> bool
Config.default_ttl_ms: Option<u64>    // None = never expire
```

## 9. Platform tuning

| Area | Linux | macOS |
|---|---|---|
| Sleep/wake | `futex` with a timeout, process-shared | `os_sync_wait_on_address_with_timeout` (shared flag, macOS 14.4+), looked up at run time; else `__ulock` operation 3 |
| Reserving memory | `posix_fallocate`; `MADV_POPULATE_WRITE` for prefaulting | Prefault by touching pages, using the real page size (16 KB on Apple silicon) |
| Huge pages | Optional `MADV_HUGEPAGE` for regions and chunks | Not available |
| Cache lines | 64 B, but separate by 128 B because of adjacent-line prefetch | 128 B on Apple silicon |

- **Skip the wake call when nobody is waiting.** Today every `send` makes a system call. A shared
  `waiters` count, checked after publishing with sequentially consistent ordering, avoids it. A
  consumer that dies while waiting leaves the count too high, which only costs extra wake calls.
- **sfb chunk header:** its write and ack fields are 64 B apart, so they still share a cache line on
  Apple silicon. v4 separates them by 128 B.
- **Spin briefly before sleeping** (about 1-2 µs, tunable). Today it is 4 iterations.
- No tuning is kept without a before/after measurement on the platform it targets.

## 10. Visibility

Counters in shared memory, per channel: messages lost, slots recovered, corrupt messages.
`region.health()` returns them along with attached processes and stuck slots. The dashboard's store
panel reads chunk headers from shared memory, so it shows every process's traffic.

## 11. Testing

**Crash tests.** A test-only feature kills the process at a named point; another process then
checks the outcome.

| Killed while | Expected |
|---|---|
| Creating the region or a channel | The next process starts normally |
| Announced, not claimed | No effect |
| Payload stored, slot not claimed | No effect on the queue; chunk reclaimed later |
| Slot or batch claimed, not published | Consumers skip those slots and continue |
| Consumer claimed, not released | One lost message counted; producers continue |
| Recovering, or reclaiming a chunk | The next process completes it |
| At least once: received, not acked | Another consumer gets it, with a higher attempt number |
| At least once: acked, slot not released | Not redelivered; the slot is released |

**Other tests**
- 16 processes open the same region at once, 200 times: one region, all attached.
- Random `kill -9` stress across several producers and consumers. Every message whose `send`
  succeeded is received exactly once or counted as lost. A 1-minute run on every change, and a
  1-hour run before release.
- A frozen (`SIGSTOP`) process is never recovered and finishes correctly when resumed.
- A large message unread for over 30 seconds is still delivered.
- At-least-once `kill -9` stress: every message whose `send` succeeded is acknowledged at least once.
- The announce/claim/recover steps are model-checked with `loom`.
- Each problem in section 2 gets a regression test that fails before its fix.

**Platforms.** CI runs on Linux and macOS. All testing so far was on macOS.

**Speed.** Record a baseline after phase 1, on the Ubuntu machine. Compare throughput and
p50/p99 latency for 64 B and 4 KB messages after each phase. More than 10% slower blocks the phase.

## 12. Order of work

Independent parts are built in parallel worktrees and merged into `feat/reliability` in both repos.
Phases 1-3 can overlap; 4 needs 3; 5 needs 2 and 4. The full suite must pass after every merge.

| Phase | Contents | Layout change |
|---|---|---|
| 1. Bug fixes | Section 5, CI, lock test on Linux, speed baseline | No |
| 2. sfb v4 | 8.1, 8.2, 8.4-8.6, chunk part of 6.5 | sfb v4 |
| 3. Safe startup | Section 6, the 7.1 tables, process leases, fork handling | DMXP v2 |
| 4. Crash recovery | The rest of section 7, crash and stress tests | No |
| 5. Reclaim, at-least-once and visibility | 8.3, 7.7, section 10 | No |
| 6. Release | Docs, licence, 1-hour stress run, merge sfb then DMXP | No |

- 8.2 needs 8.3 to clean up after crashes. Until phase 5 lands, a crash can leave chunks behind,
  so phases 2–4 stay on branches.
- The v2 header reserves the fields that phases 4 and 5 need, so the layout breaks only once.
- `tests_py/producer.py` and `consumer.py` write to shared memory directly and can't take part in
  recovery. Rewrite them to use the C API in phase 3.
- The TUI crate switches from sfb's old git version to the local path in phase 2.
- After phase 6, close DMXP-MPMC issue #10 and sfb issue #1.

## 13. Left to the builder

Module layout, naming, error type structure, and exact offsets within reserved space. The 10 ms,
100 ms and 30 s timings are starting points and should be constants.

## 14. Open item

**Licence.** `Cargo.toml` says "MIT OR Apache-2.0" with a "choose a license" comment, and neither
repo has a licence file. The owner needs to confirm before phase 6.
