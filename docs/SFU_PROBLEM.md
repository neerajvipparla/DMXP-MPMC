# Why large messages have their own store

A slot in a channel has room for 1024 bytes. Messages over 921 bytes (90% of that) are kept in a
separate shared-memory store, and the slot holds a 24-byte handle. This page explains why it
works that way. [SHARED_BACKEND_INTEGRATION.md](SHARED_BACKEND_INTEGRATION.md) explains how.

The code calls the store `sfu`. It is the
[stable-fragmented-buffer](https://github.com/neerajvipparla/stable-fragmented-buffer) crate,
imported as `sfb`.

## What the store must do

1. Any process of the region can read what another one wrote.
2. A crash at any moment leaves nothing that blocks the others or takes up memory for good.
3. Memory use has a limit, and reaching it is an error, not a crash.
4. Sending does not wait for a lock in the normal case.

## Choices

| Choice | Why |
|---|---|
| A separate store, not larger slots | Every slot has the same size. With slots for 1 MB messages, a channel of 1024 would take 1 GB, even when empty. |
| Shared memory, not the sender's own memory | A handle is useless in a process that can't see the data. |
| No server that owns the data | It would add a round trip to every large message, and everyone would depend on it. |
| Chunks outside the region, not a band inside it | The region has a fixed size. Chunks are added and freed as needed, so the memory is used only while there are large messages. |
| Chunks of 32 MB, freed as a whole | Adding a message is one atomic step and a copy. There is no free list that a crash could damage. |
| One store per region, with the region's random ID | A store left over from an earlier region is refused, so a handle can't lead to someone else's data. |
| Unread messages never expire | A slow receiver must not lose messages. A full store refuses new large messages instead. |
| At most 32 chunks (1 GB) unless the creator chooses otherwise | Without a limit, a stopped receiver would use up the machine's shared memory. |

## What it costs

- **A chunk is freed only once everything in it was read.** One unread message keeps its whole
  32 MB chunk.
- **The data is copied twice**, in by the sender and out by the receiver.
- **One message must fit in one chunk**: at most 32 MB minus 384 bytes.
- **The first chunk is made with the region.** On Linux its 32 MB are reserved right away.

## Problems of the first version

| Problem | Now |
|---|---|
| Each producer and consumer had a store of its own, so receivers got empty messages. | All handles to a region in a process share one store. |
| The store was in the sender's own memory, so other processes could not read it. | The store is in shared memory. |
| Missing data was delivered as an empty message. | `receive` returns the error `large message data is missing; message skipped` and counts it. |
| A program that started could delete a store that others were using. | Only the creator of a region makes or replaces its store, while holding `admin.lock`. |
| Unread messages disappeared after 30 seconds. | They never expire. |
| Messages of crashed processes stayed forever. | DMXP finds them and frees their chunks. |
