# How DMXP uses the large-message store

[SFU_PROBLEM.md](SFU_PROBLEM.md) explains why there is a store. How the store works inside is
described in the
[stable-fragmented-buffer repository](https://github.com/neerajvipparla/stable-fragmented-buffer/blob/main/docs/phases/shm-perf-fixes.md).

## A large message, step by step

```
Sender                                      Receiver
1. announce "storing" in the claim cell
2. append_shared: copy into a chunk
3. claim a slot
4. write the handle into the slot
5. publish the slot                ───►     6. claim the slot
                                            7. resolve: copy out of the chunk
                                            8. acknowledge_shared
                                            9. release the slot
```

The code is `try_enqueue` and `dequeue` in
[Buffer_impl.rs](../src/MPMC/Buffer/Buffer_impl.rs). The order matters:

- **Storing comes before claiming a slot.** Storing can fail, and a claimed slot that is never
  published would block every receiver. After the claim there are only memory copies.
- **The announcement comes before storing.** The search for leftovers needs it (see below).
- **The slot is released last.** Until then, the handle in it protects the data.

If the message can't be sent after it was stored, for example because the channel is full, the
sender acknowledges it itself.

## Opening the store

`open_store` in [sfu/mod.rs](../src/Core/sfu/mod.rs) is the only way in, and is called with
`admin.lock` held.

- **New region**: remove what is left of an older store, create a new one with the region's
  random ID, then mark the region `READY`. A store made by a newer version is never removed; the
  call fails instead.
- **Existing region**: open the store and check its ID. If it is missing, incomplete or has
  another ID, opening fails with `the large-message store doesn't match its region`. DMXP does
  not replace it by itself, because that would hide lost messages.

The store stays when programs exit. A reset of the region deletes it.

## Freeing memory

Three things free chunks:

| Who | When | What |
|---|---|---|
| The store's cleanup, in every process | every 100 ms | sealed chunks whose messages were all acknowledged at least 5 seconds ago |
| A sender that needs a chunk at the limit | right away | fully acknowledged chunks, without the 5 seconds |
| DMXP's search for leftovers | about every 30 seconds, or when the store is full | sealed chunks that no slot refers to |

A sealed chunk accepts no more messages.

## Leftovers of a crash

If a sender dies between steps 2 and 5, or a receiver between steps 6 and 8, nobody will ever
acknowledge that message. The search in [leftovers.rs](../src/Core/region/leftovers.rs):

1. lists sealed chunks with unacknowledged messages;
2. notes every send that is going on, from the claim cells;
3. waits until those sends have ended or their processes are dead;
4. looks through every slot of every channel, with `admin.lock` held, for handles into those chunks;
5. frees the chunks that nothing refers to.

The comments in that file explain why this never frees a message that someone can still receive.
Some leftovers have to wait:

- those in a chunk that is still being written to, or that also holds an unread message;
- all of them, while a process is frozen in the middle of a send.

## Settings and limits

| Setting | Value |
|---|---|
| Chunk size | 32 MB |
| Chunks at once | 32, or `ChannelBuilder::with_max_store_chunks` when the region is created (Rust only) |
| Expiry | never |
| Largest message | 32 MB minus 384 bytes |

## Errors

| Error | Meaning |
|---|---|
| `out of shared memory` | The limit is reached, or the system has no shared memory left. DMXP has already looked for leftovers. Retry after receivers catch up. |
| `message is N bytes; the maximum is M` | It can never fit. |
| `large message data is missing; message skipped` | The slot was fine but the data is gone. Receiving goes on with the next message. |

[OPERATIONS.md](OPERATIONS.md) has the C codes, the file names and how much memory to plan for.

## Tests

| File | What it checks |
|---|---|
| [store.rs](../tests/store.rs) | Which store a process gets, and who may change it |
| [leftovers.rs](../tests/leftovers.rs) | Leftovers are freed, unread messages are not |
| [cross_process_overflow_test.rs](../tests/cross_process_overflow_test.rs) | Large messages between processes |
| [crash_stress.rs](../tests/crash_stress.rs) | Random kills under load |
