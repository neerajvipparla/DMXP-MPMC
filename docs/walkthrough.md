# Code tour

Where to find things, and what happens when a program sends or receives.
[ARCHITECTURE.md](ARCHITECTURE.md) explains the design; read that first.

## The two repositories

| Repository | What it does |
|---|---|
| DMXP-MPMC | The queue: regions, channels, crash recovery, and the C, Python and Go interfaces |
| [stable-fragmented-buffer](https://github.com/neerajvipparla/stable-fragmented-buffer) | The store for messages over 921 bytes. It also works without DMXP. |

DMXP expects the second one in a folder next to it.

## Where things are

| Path | Contents |
|---|---|
| [src/MPMC/builder.rs](../src/MPMC/builder.rs) | `ChannelBuilder`, for opening with settings |
| [src/MPMC/producer.rs](../src/MPMC/producer.rs), [consumer.rs](../src/MPMC/consumer.rs) | `Producer` and `Consumer`: where most programs start: sending, receiving, noticing that all producers are gone |
| [src/MPMC/Buffer/Buffer_impl.rs](../src/MPMC/Buffer/Buffer_impl.rs) | The queue itself: claiming, publishing, releasing, sleeping and waking |
| [src/MPMC/Buffer/layout.rs](../src/MPMC/Buffer/layout.rs) | Every shared structure, byte by byte |
| [src/channel_key.rs](../src/channel_key.rs) | Channel names and numbers, and their rules |
| [src/MPMC/Buffer/patience.rs](../src/MPMC/Buffer/patience.rs) | Waiting for room in a full channel |
| [src/MPMC/Buffer/stall.rs](../src/MPMC/Buffer/stall.rs) | Noticing that a slot has been stuck for too long |
| [src/Core/region/](../src/Core/region/mod.rs) | Opening regions, locks, who is alive, claim cells, recovery, leftovers |
| [src/Core/sfu/mod.rs](../src/Core/sfu/mod.rs) | Opening the large-message store |
| [src/Core/futex.rs](../src/Core/futex.rs) | Sleeping and waking across processes, on Linux and macOS |
| [src/Core/SharedMemory.rs](../src/Core/SharedMemory.rs) | Creating and mapping shared memory |
| [src/Core/alloc/mod.rs](../src/Core/alloc/mod.rs) | `SharedMemoryAllocator`, a thin layer over `Region` |
| [src/error.rs](../src/error.rs) | `DmxpError` |
| [src/ffi.rs](../src/ffi.rs), [include/dmxp.h](../include/dmxp.h) | The C interface |
| [python/](../python/README.md) | The Python package, on top of the C interface |
| [go/](../go/README.md) | The Go package, on top of the C interface |
| [tui/](TUI_DEMO_GUIDE.md) | The terminal monitor |

## Opening a channel

`Producer::open`, `Consumer::open` and `ChannelBuilder` all do the same things:

1. Open the region: `Region` in [region/mod.rs](../src/Core/region/mod.rs) takes `admin.lock`,
   then attaches to the region or creates it. Handles in one process share one mapping.
2. Register the process and take its lease file
   ([process.rs](../src/Core/region/process.rs), [locks.rs](../src/Core/region/locks.rs)).
3. Start the maintenance thread, which cleans up after dead processes about every 500 ms
   ([maintenance.rs](../src/Core/region/maintenance.rs)).
4. Find the channel by name or number, or create it. Grow it if a larger capacity was asked for
   ([channels.rs](../src/Core/region/channels.rs)).

## Sending

`Producer::send` calls `RingBuffer::enqueue_within`, which tries `try_enqueue` until there is room or
the time is up:

1. `begin` checks that the region is still valid and takes this thread's claim cell.
2. For a large message, `announce_storing` notes that in the claim cell, and `store_body` copies it
   into the store.
3. `claim_tail` announces the position in the claim cell, then moves `tail`.
4. `commit` writes the slot, and `publish` updates its sequence number.
5. `wake` wakes a receiver, if one sleeps.

If the channel has grown since this process last looked, `claim_tail` refuses, `update_view` looks
up the new ring, and the send starts again ([growth.rs](../src/Core/region/growth.rs)).

If the channel is full, `explain_full` checks whether a dead receiver is the cause. If so, it starts a
repair. The sender pauses and tries again ([patience.rs](../src/MPMC/Buffer/patience.rs)). When its
time is up, which is at once for `try_send`, the caller gets `ChannelFull`.

## Receiving

`Consumer::receive` and the other receives call `RingBuffer::dequeue`:

1. `claim_head` announces the position, then moves `head`.
2. `decode` checks the slot and copies the message out, from the store if it is large.
3. A large message is acknowledged to the store (`acknowledge_shared`).
4. `release` frees the slot for senders.

A slot that recovery marked as abandoned is skipped. A damaged message is returned as an error
once, and receiving goes on after it.

If a slot's sequence number is ahead of a cursor that hasn't moved, the channel's memory is damaged.
Sending, receiving and peeking then fail with `ChannelDamaged` instead of trying forever.

Waiting is in `Consumer::wait_for`: try, poll for 2 microseconds, then sleep in
`wait_for_data` until a sender wakes it, for at most 100 ms at a time.

## After a crash

1. Someone notices: the maintenance thread, a process that opens the region, or a sender or
   receiver that was stuck on a slot for 10 ms.
2. If the lease file of a process can be locked, that process is dead
   (`liveness` in [process.rs](../src/Core/region/process.rs)).
3. `recover_process` in [recovery.rs](../src/Core/region/recovery.rs) repairs the slots it had
   claimed and frees its table entries. [claims.rs](../src/Core/region/claims.rs) explains how
   it tells an abandoned slot from a slow one.
4. [leftovers.rs](../src/Core/region/leftovers.rs) later frees large messages that it left in
   the store.

## Tests

| File | What it checks |
|---|---|
| [region.rs](../tests/region.rs) | Safe startup, across processes |
| [crash.rs](../tests/crash.rs) | A process killed or paused at every step |
| [grow.rs](../tests/grow.rs) | Growing a channel in use, with crashes at every step |
| [crash_stress.rs](../tests/crash_stress.rs) | Random kills under full load |
| [loom_model.rs](../tests/loom_model.rs) | Models of the lock-free steps, in every order (`--features loom`) |
| [ring_wakeup.rs](../tests/ring_wakeup.rs) | Waiting receivers wake promptly |
| [layout.rs](../tests/layout.rs) | The shared-memory layout |
| [ffi.rs](../tests/ffi.rs), [tests/c/](../tests/c), [python/tests/](../python/tests) | The C and Python interfaces |

## If you change something

- **The shared-memory layout**: raise `LAYOUT_VERSION` and update
  [MEMORY_LAYOUT.md](MEMORY_LAYOUT.md).
- **The order of steps in sending or receiving**: read the comments in `claims.rs` and
  `leftovers.rs` first, and update the loom models. Recovery depends on that order.
- **The C interface**: update `include/dmxp.h` and `python/src/dmxp/_ffi.py`.
