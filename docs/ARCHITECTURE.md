# Architecture

DMXP has no server. Every process maps the same shared memory and does its own work there.
Details and the reasons for them are in the module documentation under
[`src/Core/region/`](../src/Core/region/mod.rs); this page is the map.

## Parts

<img src="diagrams/overview.svg" width="100%" alt="Programs in Rust, C or Go, and Python each load the DMXP library and map the same region of shared memory; there is no server. The region holds, in this order, the header and channel table, the process table, the claim cells, the recovery log, a reserved area, the channel names and the channel rings. Messages over 921 bytes are kept in a separate shared-memory store made of a control file and 32 MB chunks, and the ring slot holds a handle to them. Lock files outside the region show which processes are alive.">

| Part | What it holds | Code |
|---|---|---|
| Region | header, channel table, process table, claim cells, recovery log, channel names, channel bands | [layout.rs](../src/MPMC/Buffer/layout.rs) |
| Large-message store | 32 MB chunks for messages over 921 bytes | [sfu/mod.rs](../src/Core/sfu/mod.rs), [stable-fragmented-buffer](https://github.com/neerajvipparla/stable-fragmented-buffer) |
| Lock files | `admin.lock` and one lease file per attached process | [locks.rs](../src/Core/region/locks.rs) |

A region has a name (`default` unless set). Regions share nothing. The parts of a region, in
memory layout version 4:

| Offset | Bytes | Part |
|---:|---:|---|
| 0 | 98,432 | header and channel table (256 entries of 384 bytes) |
| 98,432 | 16,384 | process table (128 entries of 128 bytes) |
| 114,816 | 131,072 | claim cells (1,024 of 128 bytes) |
| 245,888 | 128 | recovery log |
| 246,016 | 896 | reserved, zero |
| 246,912 | 32,768 | channel names (256 entries of 128 bytes) |
| 279,680 | rest | channel bands |

[MEMORY_LAYOUT.md](MEMORY_LAYOUT.md) has every field.

## Channel names

A channel is a number from 0 to 255, and may have a name. The name is in the `ChannelInfo` table,
under the channel's number, and counts only while the channel is active. It is written before the
channel is marked active, so a process that dies half-way leaves neither. A new name takes the
highest free number. Sending and receiving never read the table.

## Sending and receiving

A channel is a ring of 1088-byte slots with two counters: `tail` (next to send) and `head`
(next to receive). Each slot has a sequence number that says whether it is free or holds a message.

<img src="diagrams/message.svg" width="100%" alt="The life of one message in a channel ring, drawn with 8 slots. Head is 10 and tail is 13: positions 10 to 12 hold unread messages with sequence numbers 11 to 13, and the other slots are free. The message being followed goes to position 13 in slot 5. To send, a thread writes its claim cell, moves tail to 14, writes the slot, sets the sequence to 14, then clears the claim cell and wakes a sleeping receiver. To receive it, a thread writes its claim cell, moves head to 14, copies the message out, sets the sequence to 21, then clears the claim cell. A message of up to 921 bytes is in the slot; a larger one is copied to the store first and the slot holds a 24-byte handle.">

To send, a thread:

1. notes in its claim cell which position it is about to take;
2. moves `tail` forward with a compare-and-swap;
3. writes the message into the slot;
4. publishes it by updating the slot's sequence number;
5. clears its claim cell, and wakes a sleeping receiver if there is one.

Receiving is the same with `head`: claim, copy the message out, release the slot. No lock is
taken on this path.

A sender on a full channel looks again after pauses that grow from 1 microsecond to at most
1 millisecond, until its time limit. Receivers don't tell senders that there is room, which
would cost every receive a look at shared memory. A send that finds room reads no clock for the
wait. While waiting, each attempt also notices a reset, a fork and damaged memory.

A receiver on an empty channel polls for 2 microseconds and then sleeps
(futex on Linux, `os_sync_wait_on_address` on macOS, or `__ulock` before macOS 14.4).

A message of 921 bytes or less is stored in the slot. A larger one is written to the store,
and the slot holds a 24-byte handle. The data is copied in by the sender, before it takes a slot,
and copied out by the receiver, which acknowledges it before it releases the slot.

## Growing a channel

<img src="diagrams/growth.svg" width="100%" alt="A channel that grew from 4 to 8 slots has two rings. band_start is 10: positions below 10 are in the old ring, and 10 and above are in the new one. Head is 8, so receivers take positions 8 and 9 from the old ring before position 10 from the new ring. Tail is 11, so senders write only into the new ring. Nothing is copied or moved.">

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
opener replaces it. Producers and consumers both create the region and the channel if they are
missing, so programs can start in any order. See [mod.rs](../src/Core/region/mod.rs).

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

<img src="diagrams/recovery.svg" width="100%" alt="A process dies and the kernel releases the lock on its lease file. Another process can then take that lock, so it knows the owner is dead, and under admin.lock it repairs the slots the dead process had claimed. A slot claimed for sending but not published gets a skip marker, so receivers pass over it. A slot claimed for receiving but not released is freed and one lost message is counted. Each repair is written to the recovery log first, so another process can finish it.">

- Claimed for sending, not published: publish a marker that receivers skip.
- Claimed for receiving, not released: free the slot and count one lost message.

The claim cells tell an abandoned slot from a slow one. Each repair is written to the recovery
log first, so it can be finished if the repairing process dies too. See
[claims.rs](../src/Core/region/claims.rs) and [recovery.rs](../src/Core/region/recovery.rs).

## Leftover large messages

A crash can leave a large message in the store that no slot refers to. DMXP searches for
chunks that nothing refers to and frees them, about every 30 seconds, or sooner when the store
is full. See [leftovers.rs](../src/Core/region/leftovers.rs).
