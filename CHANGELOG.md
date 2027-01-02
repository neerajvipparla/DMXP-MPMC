# Changelog

## Unreleased

**Breaking.** Stop every program that uses a region, and reset it, before you update: programs of both
versions can't use the same region.

- The Rust package and library are called `dmxp`, and the C library `libdmxp`.
- A channel can have a name: `Producer::open("jobs")`. A new name gets the highest free number. A
  channel with a name can't be opened by its number. Shared-memory layout version 4.
- Programs can start in any order: a Rust consumer also creates the region and the channel.
- A capacity means "at least". Opening a smaller channel with it grows the channel.
- `send` and `send_batch` wait up to 5 seconds for room in a full channel. New: `send_timeout`,
  `send_batch_timeout`, and `try_send` and `try_send_batch`, which never wait. A full channel is
  `DmxpError::ChannelFull`, still of the kind `WouldBlock`.
- `receive` waits for a message, for ever. What was `receive` is `try_receive`, and what was
  `receive_blocking` is `receive`. It fails when every producer is gone only if you ask for it with
  `ChannelBuilder::disconnect_after`. `peek_blocking` is now `peek_timeout(Duration::MAX)`.
- `ChannelBuilder::new` takes the channel, and the methods have shorter names: `region`, `capacity`,
  `region_size`, `max_store_chunks`, `disconnect_after`, `producer`, `consumer`.
- Everything a program needs is in the root of the crate: `use dmxp::{Consumer, Producer};`.
- Growing or removing a channel that doesn't exist fails with `DmxpError::ChannelNotFound`.
- The monitor shows the names of channels.
- C: `dmxp_producer_open` and `dmxp_consumer_open` replace `dmxp_producer_new` and `dmxp_consumer_new`.
  They take a name or a number as a string, and a `dmxp_options` with the region, the capacity and
  `disconnect_after_ms`. Sends wait for room; `dmxp_producer_send_timeout` and
  `dmxp_producer_send_batch_timeout` take a limit. New: `dmxp_channel_remove`,
  `dmxp_producer_channel_id`, `dmxp_consumer_channel_id`. `dmxp_channel_grow` takes the region and the
  channel as strings. `dmxp_channel_count` and `dmxp_list_channels` are gone. A channel that can't be
  removed because it is in use is `DMXP_ERROR_BUSY`.
- C: `dmxp_status_json` describes a region without opening it, and `dmxp_region_reset` resets one.
- Python: `Producer("jobs", region=..., capacity=...)`, and `Consumer` with the same and
  `disconnect_after`. `receive` returns a `Message` with `data`, `meta`, `text()` and `json()` instead of a
  tuple, and waits for ever unless told otherwise. `send` waits up to 5 seconds for room. New:
  `try_send`, `send_json`, `try_receive`, `for message in consumer`, `remove_channel`, and an exception
  class for each common error. Handles work in a forked child. Ctrl-C no longer loses a message that
  arrives at the same time. `channel_count` and `list_channels` are gone.
- Python: asyncio. `await consumer.receive_async()`, `async for message in consumer`,
  `await producer.send_async()`, `send_json_async` and `send_batch_async`. They never block the event
  loop. A cancelled receive has taken no message, and a cancelled send has sent nothing.
- DMXP's background thread no longer takes signals meant for the program. On Linux, a Ctrl-C that came
  together with a message could lose the message.
- New command `dmxp`, in the Python package: `status`, `doctor`, `send`, `peek` and `reset`.
- The C archives and the wheels contain the licences of the software that is compiled into the
  library, in `THIRD-PARTY-LICENSES`.

## 0.1.0 (2026-12-30)

First public beta. The API, the C ABI and the shared-memory layout may still change.

- Lock-free multi-producer, multi-consumer message queue in shared memory, for processes on one machine
  (Linux and macOS).
- Channels with blocking and non-blocking receive, and batch operations.
- Large messages go through `stable-fragmented-buffer`.
- Recovery when a process using the queue dies.
- A channel can be grown while it is in use (`grow_channel`), without losing or reordering
  messages. A bigger channel only buys time if nobody receives. Shared-memory layout version 3.
- A C interface (`include/dmxp.h`, built as a `cdylib`).
- A Python package, `dmxp`.
