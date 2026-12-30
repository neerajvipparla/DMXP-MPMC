# Architecture

DMXP has no server. Every process maps the same shared memory and does its own work there.
Details and the reasons for them are in the module documentation under
[`src/Core/region/`](../src/Core/region/mod.rs); this page is the map.

## Parts

| Part | What it holds | Code |
|---|---|---|
| Region | header, channel table, process table, claim cells, recovery log, channel bands | [layout.rs](../src/MPMC/Buffer/layout.rs) |
| Large-message store | 32 MB chunks for messages over 921 bytes | [sfu/mod.rs](../src/Core/sfu/mod.rs), [stable-fragmented-buffer](https://github.com/neerajvipparla/stable-fragmented-buffer) |
| Lock files | `admin.lock` and one lease file per attached process | [locks.rs](../src/Core/region/locks.rs) |

A region has a name (`default` unless set). Regions share nothing.

## Sending and receiving

A channel is a ring of 1088-byte slots with two counters: `tail` (next to send) and `head`
(next to receive). Each slot has a sequence number that says whether it is free or holds a message.

To send, a thread:

1. notes in its claim cell which position it is about to take;
2. moves `tail` forward with a compare-and-swap;
3. writes the message into the slot;
4. publishes it by updating the slot's sequence number;
5. wakes a sleeping receiver if there is one.

Receiving is the same with `head`: claim, copy the message out, release the slot. No lock is
taken on this path. A receiver on an empty channel polls for 2 microseconds and then sleeps
(futex on Linux, `os_sync_wait_on_address` on macOS, or `__ulock` before macOS 14.4).

A message of 921 bytes or less is stored in the slot. A larger one is written to the store,
and the slot holds a 24-byte handle. The data is copied in by the sender and copied out by the receiver.

## Growing a channel

A channel can get more slots while it is in use. It gets a second, larger ring, and nothing is
moved: new messages go into the new ring, and receivers empty the old one first.

`tail` also counts how often the channel has grown, so a sender that only knows the old ring
cannot claim a slot. A receiver that finds the channel empty compares that count before it believes
it. Growing happens under `admin.lock` and is written to the recovery log first, so if the program
that does it dies, the next one to take the lock finishes it. See
[growth.rs](../src/Core/region/growth.rs).

## Opening a region

Creating, opening, resetting, and creating, growing or removing channels happen while holding
`admin.lock`. A region is marked `READY` last, so a half-made one is never used; the next
opener replaces it. See [mod.rs](../src/Core/region/mod.rs).

## Who is alive

Each attached process has an entry in the process table and holds an `flock` lock on its own
lease file. The kernel releases that lock however the process ends. If the lock can be taken,
the process is dead. A paused process keeps it. If the lease cannot be checked, the process is
treated as alive. PIDs are never used for this.

A forked child closes its copies of the lock files, and its old handles fail.

## Crash recovery

A dead process can leave a slot claimed and unfinished, which would block its channel.
Recovery runs when a region is opened, about every 500 ms while it is open, and when a sender
or receiver is stuck.

- Claimed for sending: publish a marker that receivers skip.
- Claimed for receiving: free the slot and count one lost message.

The claim cells tell an abandoned slot from a slow one. Each repair is written to the recovery
log first, so it can be finished if the repairing process dies too. See
[claims.rs](../src/Core/region/claims.rs) and [recovery.rs](../src/Core/region/recovery.rs).

## Leftover large messages

A crash can leave a large message in the store that no slot refers to. DMXP searches for
chunks that nothing refers to and frees them, about every 30 seconds, or sooner when the store
is full. See [leftovers.rs](../src/Core/region/leftovers.rs).
