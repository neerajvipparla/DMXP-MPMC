# Growing a channel while it is in use

Approved in conversation on 2026-12-30. Growing is built now. Shrinking and reusing the old
ring's memory are not, but the layout leaves room for them.

## What it does

`grow_channel(channel, capacity)` makes sure that a channel has at least `capacity` slots, while
programs send and receive. No message is lost, copied, delivered twice or reordered. It returns
the capacity that the channel has afterwards. If it is large enough already, nothing changes.

| Interface | Form |
|---|---|
| Rust | `SharedMemoryAllocator::grow_channel(channel_id: u32, capacity: usize) -> io::Result<usize>` |
| Rust, with the lock held | `Region::grow_channel(&mut AdminGuard, channel: u32, capacity: usize) -> io::Result<usize>` |
| C | `int32_t dmxp_channel_grow(uint32_t channel_id, uint32_t capacity, uint32_t *capacity_out)`; `capacity_out` may be null |
| Python | `dmxp.grow_channel(channel, capacity) -> int` |
| Command line | `DMXP_REGION=name cargo run --release --example grow_channel -- CHANNEL CAPACITY` |

It opens the existing region and never creates a region or channel.

| Problem | Rust | C |
|---|---|---|
| Capacity isn't a power of two, at least 2 | kind `InvalidInput` | -2 |
| No such region or channel | `RegionNotFound`, `ChannelNotFound` | -13 |
| Not enough free memory in the region | `OutOfSharedMemory` | -12 |
| Messages from before the previous growth are still unread or being received | `GrowthPending { channel }` | -14 `DMXP_ERROR_BUSY` (new) |

## How it works

Positions only go up. A channel has a current ring and, after a growth, an old one. `band_start`
is the first position of the current ring; lower positions are in the old one. So nothing moves:
receivers go through the old ring to its end and continue in the new one.

A process keeps its own copy of where the rings are (a *view*). It must never use an outdated one:

- **Senders.** `tail` holds the position in its low 56 bits, then 7 bits that count growths, then
  a *sealed* bit. A sender compares the upper bits with its view. Its compare-and-swap covers all
  of them, so a claim can't succeed with an outdated view.
- **Receivers.** A new message is never in the old ring, so an outdated view can only make a
  channel look empty. Before believing that, or sleeping, a receiver compares `growths`.
- Whoever is outdated ends its claim, takes `admin.lock`, and reads the new view. The lock also
  makes it wait for a growth in progress, or finish it if the growing process died.

Growing, under `admin.lock`:

1. Repair what dead processes left. Refuse if a slot of the old ring isn't released yet.
2. Clear the new ring's slots. This is the slow part. Sends and receives go on
   meanwhile; only what needs `admin.lock` waits, such as opening a channel.
3. Write the growth to the recovery log. From here on, whoever has the lock next finishes it.
4. Seal `tail`. Its position becomes `band_start`.
5. Give each new slot its sequence number.
6. Record the old ring, `band_start`, and the new ring.
7. Raise `growths`, then store `tail` with the new count and without the seal.
8. Clear the log.

Steps 4 to 7 can be repeated from any point.

Recovery, the search for leftovers and channel removal look at both rings.

## Limits

- The old ring's memory stays taken until the channel is removed or the region is reset.
- The region itself doesn't grow.
- The next growth has to wait until every message from before the last one was received.
- A growing process that is stopped holds up senders, and receivers that found the channel empty.
  They fail with `TimedOut` after 10 seconds, like everything that waits for `admin.lock`.
- A process that is stopped while it uses a slot of the old ring prevents the next growth.
- Layout version 3: all programs on a region must use the same version.

## Alternatives

- *Copying unread messages into the bigger ring* has to stop receivers too, and a crash halfway
  could lose or double messages.
- *Reserving the largest size up front* needs that memory for every channel, and doesn't help
  one that turns out too small.
