# API reference

The public calls in Rust, Python, Go and C. For how to use them, see the [Guide](GUIDE.md).
For what error messages mean, see [Errors](OPERATIONS.md#errors).

## Channels

Wherever a call takes a channel, it takes a name or a number.

- A number is 0 to 255.
- A name is 1 to 64 bytes of UTF-8, with no control characters and no white space at its ends.
- Text of only ASCII digits means that number: `"7"` is the same as `7`.

See [Channel names and numbers](GUIDE.md#channel-names-and-numbers).

## Opening, sending and receiving

Opening a producer or a consumer creates the region and the channel if they are missing, with
1,024 slots. A capacity that you give means "at least": a smaller channel grows. Without one, an
existing channel stays as it is.

| Behaviour | Rust | Python | Go |
|---|---|---|---|
| Send, waiting for room up to 5 s | `send` | `send` | `Send` |
| Send with your own limit | `send_timeout` | `send(data, timeout)` | `SendContext` |
| Send without waiting | `try_send` | `try_send` | `TrySend` |
| Receive, waiting for ever | `receive` | `receive()` | `Receive` |
| Receive with a limit | `receive_timeout` | `receive(timeout)` | `ReceiveContext` |
| Receive without waiting | `try_receive` | `try_receive` | `TryReceive` |

In C a timeout in milliseconds chooses: 0 never waits, a negative one waits for ever.

Each message goes to one receiver, and is delivered at most once.

## Rust

Crate `dmxp`. Calls return `std::io::Result`. Get the exact cause with
`DmxpError::from_io(&error)`. Everything you need is in the root of the crate:

```rust
use dmxp::{ChannelBuilder, ChannelKey, Consumer, DmxpError, MessageMeta, Producer, Region};
```

Run `cargo doc --open` for more.

### Opening

`Producer::open(channel)` and `Consumer::open(channel)` use the usual settings. A channel is a
`&str`, a `String`, a `u32` or an `i32`. For other settings, start with
`ChannelBuilder::new(channel)`, and end with `producer()` or `consumer()`.

| Method | Effect | Default |
|---|---|---|
| `region(name)` | Region, 1 to 40 bytes | `DMXP_REGION`, else `default` |
| `capacity(usize)` | At least this many slots, a power of two, at least 2. A smaller channel grows. | 1024 for a new channel |
| `region_size(usize)` | Region size in bytes. Used when the region is created. | `DMXP_REGION_SIZE`, else 128 MB (less in a small `/dev/shm`) |
| `max_store_chunks(u32)` | 32 MB chunks for large messages. Used when the region is created. | 32 |
| `disconnect_after(Duration)` | For consumers: `receive` fails with `Disconnected` once the channel is empty and has had no live producer for this long | Never |

Opening fails with `InvalidInput` (region name, size, channel, capacity, or the number of a
channel that has a name), `OutOfSharedMemory`, `TableFull`, `IncompatibleVersion`,
`IncompatibleStore`, `StoreUnusable`, or, with `capacity`, `GrowthPending`.

### Producer

Can be cloned and shared between threads.

| Method | Effect |
|---|---|
| `send(message: impl AsRef<[u8]>)` | Sends. If the channel is full, waits up to 5 seconds. |
| `send_timeout(message, Duration)` | Waits up to the limit. `Duration::MAX` waits for ever. |
| `try_send(message)` | Never waits |
| `send_batch(&[&[u8]])` | All or none. Waits as `send` does. |
| `send_batch_timeout(&[&[u8]], Duration)`, `try_send_batch(&[&[u8]])` | As for one message |
| `channel_id()` | `u32` |
| `channel_name()` | `Option<&str>` |

A send that finds no room, also `try_send`, fails with `ChannelFull`, of kind `WouldBlock`, and
nothing was sent. It can also fail with `MessageTooLarge`, `OutOfSharedMemory` (at once, when
the large-message store is full), `ChannelDamaged`, `RegionReset`, `UsedAfterFork` or
`TableFull`. A batch with more messages than the channel has slots fails at once with
`InvalidInput`.

### Consumer

Can be cloned and shared between threads. Each message goes to one consumer.

| Method | Returns |
|---|---|
| `receive()` | `Vec<u8>`. Waits. |
| `receive_timeout(Duration)` | `Option<Vec<u8>>`. `None` after the limit. |
| `try_receive()` | `Option<Vec<u8>>`. `None` if empty. Does not wait. |
| `receive_with_meta()` | `(MessageMeta, Vec<u8>)` |
| `receive_timeout_with_meta(Duration)`, `try_receive_with_meta()` | `Option<(MessageMeta, Vec<u8>)>` |
| `peek()` | `Option<(MessageMeta, Vec<u8>)>`. The message stays in the channel. Does not wait. |
| `peek_timeout(Duration)` | The same, waiting. `Duration::MAX` waits for ever. |
| `is_disconnected()` | `bool`: empty, and no live producer now |
| `channel_id()` | `u32` |
| `channel_name()` | `Option<&str>` |

Receive and peek can fail with `CorruptMessage` or `PayloadMissing` (one message is lost, keep
receiving), `ChannelDamaged`, `RegionReset`, `UsedAfterFork` or `TableFull`. Only `receive` and
`receive_with_meta` fail with `Disconnected`, and only with `disconnect_after`.

### Errors and metadata

`DmxpError` variants: `ChannelFull`, `MessageTooLarge { size, max }`, `CorruptMessage`,
`PayloadMissing`, `ChannelDamaged { channel }`, `Disconnected`, `RegionNotFound`,
`ChannelNotFound { channel, region }`, `ChannelHasName { channel, name }`,
`IncompatibleVersion { found, expected }`, `IncompatibleStore`, `StoreUnusable`,
`OutOfSharedMemory`, `TableFull`, `Busy`, `GrowthPending { channel }`, `UsedAfterFork`,
`RegionReset`, `DeliveryModeMismatch`, `StaleDelivery`. The enum is non-exhaustive, so a
`match` needs a `_` arm.

`MessageMeta` fields: `message_id`, `timestamp_ns` (since the Unix epoch), `channel_id`,
`message_type` (1), `sender_pid`, `sender_runtime` (1), `flags` (0), `payload_len`, `overflow`
(1 for a large message).

`message_id` counts up from 0 for each producer that a program opens (clones share the count).
It can have gaps, and it is not unique between producers.

### Regions and channels

For looking after a region. Here a number also finds a channel that has a name.

| Call | Returns |
|---|---|
| `Region::attach(name)` | An open region, or `NotFound`. The default region is called `default`. |
| `Region::reset(name, force)` | Deletes the region and its messages. `Busy` if in use, unless `force`. |
| `region.list_channels()` | A `ChannelStatus` for each channel: `id`, `name`, `capacity`, `head`, `tail`, `in_old_ring` (how many of the messages from `head` to `tail` are still in the ring from before the channel last grew). `waiting()` is `tail - head`. |
| `region.channel_count()` | `usize` |
| `region.channel_counters(id)` | `Option` of `lost_messages`, `recovered_slots`, `corrupt_messages` |
| `region.grow_channel(channel, capacity)` | [Grows](GUIDE.md#grow-a-channel) a channel to at least `capacity` slots while it is in use, and returns the capacity it has now. `InvalidInput`, `ChannelNotFound`, `OutOfSharedMemory`, `GrowthPending`. |
| `region.remove_channel(channel)` | Removes a channel, its name and its messages. `Busy` if it is open. |

## Python

Module `dmxp`. A channel is a `str` or an `int`.

| Call | Effect |
|---|---|
| `Producer(channel, *, region=None, capacity=None)` | A producer |
| `Consumer(channel, *, region=None, capacity=None, disconnect_after=None)` | A consumer. `disconnect_after` is in seconds. |
| `producer.send(data, timeout=5.0)` | Sends `str` (as UTF-8), `bytes`, `bytearray` or `memoryview`. Waits for room. `timeout=None` waits for ever. Raises `ChannelFull`. |
| `producer.try_send(data)` | The same, without waiting |
| `producer.send_json(value, timeout=5.0)` | Sends `value` as JSON |
| `producer.send_batch(messages, timeout=5.0)` | All or none |
| `consumer.receive(timeout=None)` | A `Message`, or `None` if nothing came in time. `None` waits for ever. |
| `consumer.try_receive()` | A `Message` or `None`, without waiting |
| `consumer.peek(timeout=0)` | The same. The message stays in the channel. |
| `for message in consumer` | Receives until the consumer is closed. With `disconnect_after` it also ends when the senders are gone. |
| `await consumer.receive_async(timeout=None)` | `receive` for asyncio. If it is cancelled, it has taken no message. |
| `async for message in consumer` | The loop for asyncio |
| `await producer.send_async(data, timeout=5.0)`, `send_json_async`, `send_batch_async` | The sends for asyncio. If one is cancelled, it has sent nothing. |
| `close()`, `closed`, `with` | Close a producer or consumer. Safe to call twice. |
| `grow_channel(channel, capacity, *, region=None)` | The capacity the channel has now, at least `capacity`. See [Grow a channel](GUIDE.md#grow-a-channel). |
| `remove_channel(channel, *, region=None)` | Removes a channel, its name and its messages. Raises `Busy` if it is open. |

A `Message` has `data` (bytes), `meta`, `text()` and `json()`. `bytes(message)` and
`len(message)` work. `meta` has the fields of `FFIMessageMeta` in [dmxp.h](../include/dmxp.h).

A failed call raises `dmxp.DMXPError`, whose `code` is a [result code](#result-codes). These
subclasses name the common cases: `ChannelFull`, `Disconnected`, `NotFound`, `MessageTooLarge`,
`OutOfMemory`, `IncompatibleVersion`, `Busy`, `Corrupt`.

Threads may share a producer or consumer. In a forked child, handles reopen by themselves.

## Go

Package `github.com/neerajvipparla/DMXP-MPMC/go`, imported as `dmxp`. A channel is a `string`.
How to build it: [Getting started](GETTING_STARTED.md#go).

| Call | Effect |
|---|---|
| `NewProducer(channel, ...Option)` | A `*Producer` |
| `NewConsumer(channel, ...Option)` | A `*Consumer` |
| `WithRegion(name)` | Option: the region |
| `WithCapacity(n)` | Option: at least `n` slots |
| `WithDisconnectAfter(d)` | Option: `Receive` fails with `ErrDisconnected` once the channel is empty and has had no live producer for this long |
| `Send([]byte) error` | If full, waits up to 5 seconds, then `ErrChannelFull` |
| `SendContext(ctx, []byte) error` | Waits until `ctx` ends |
| `TrySend([]byte) error` | Never waits |
| `Receive() (Message, error)` | Waits for ever |
| `ReceiveContext(ctx) (Message, error)` | Waits until `ctx` ends. With a deadline, never `ErrDisconnected`. |
| `TryReceive() (Message, bool, error)` | Never waits. The `bool` says whether there was a message. |
| `Close() error` | Ends the calls in progress with `ErrClosed` |

A `Message` has `Data` (`[]byte`) and `Meta`. Compare errors with `errors.Is`:
`ErrChannelFull`, `ErrDisconnected`, `ErrNotFound`, `ErrMessageTooLarge`, `ErrOutOfMemory`,
`ErrIncompatibleVersion`, `ErrBusy`, `ErrCorrupt`, `ErrInvalidArgument`, `ErrInternal`,
`ErrClosed`.

Goroutines may share a producer or a consumer. There are no batch calls.

## C

Header [include/dmxp.h](../include/dmxp.h). Link with `-ldmxp`. Build and rules:
[BUILDING_CONSUMERS.md](BUILDING_CONSUMERS.md#c).

```c
typedef struct dmxp_options {
    size_t      size;                 /* sizeof(dmxp_options) */
    const char *region;               /* NULL: DMXP_REGION or the default */
    uint32_t    capacity;             /* 0: default, no growing */
    int32_t     disconnect_after_ms;  /* consumers; 0: never */
} dmxp_options;

ProducerHandle *dmxp_producer_open(const char *channel, const dmxp_options *options);
ConsumerHandle *dmxp_consumer_open(const char *channel, const dmxp_options *options);
```

`options` may be `NULL`. The header has the full declarations of these:

| Function | Effect |
|---|---|
| `dmxp_producer_open`, `dmxp_consumer_open` | A handle, or `NULL`. The reason is in `dmxp_last_error` and `dmxp_last_error_code`. |
| `dmxp_producer_send(h, data, len)` | If full, waits up to 5 seconds, then `CHANNEL_FULL` |
| `dmxp_producer_send_timeout(h, data, len, timeout_ms)` | 0 never waits, a negative timeout waits for ever |
| `dmxp_producer_send_batch`, `dmxp_producer_send_batch_timeout` | The same for a batch: all or none |
| `dmxp_consumer_receive_ext(h, timeout_ms, out_buf, out_len, out_meta)` | `SUCCESS`, `EMPTY` (timeout 0), `TIMEOUT`, `DISCONNECTED` (negative timeout with `disconnect_after_ms`), `INVALID_ARG` (buffer too small), `CORRUPT` |
| `dmxp_consumer_receive(h, blocking, out_buf, out_len)` | As `receive_ext` with timeout -1 (`blocking`) or 0 |
| `dmxp_consumer_peek`, `dmxp_consumer_peek_timeout` | As receive, and the message stays. `peek` does not wait. |
| `dmxp_consumer_disconnected(h)` | 1 if empty with no live producer now, 0 if not, or a negative code |
| `dmxp_producer_channel_id`, `dmxp_consumer_channel_id` | The number of the channel |
| `dmxp_producer_free`, `dmxp_consumer_free` | Close a handle. `NULL` is allowed. |
| `dmxp_channel_grow(region, channel, capacity, &out)` | [Grows](GUIDE.md#grow-a-channel) a channel |
| `dmxp_channel_remove(region, channel)` | Removes a channel, its name and its messages |
| `dmxp_region_reset(region, force)` | Deletes the region |
| `dmxp_status_json(region, buf, len)` | Writes the state of the region as JSON. Returns the length needed, as `snprintf` does, or a negative code. |
| `dmxp_last_error`, `dmxp_last_error_code` | Text and code of this thread's last failure |

In the calls on a whole region, a `NULL` region means `DMXP_REGION` or the default. The table
leaves out the prefix of the codes: `CHANNEL_FULL` is `DMXP_ERROR_CHANNEL_FULL`, and `SUCCESS`
is `DMXP_SUCCESS`.

### Result codes

| C name | Value |
|---|---|
| `DMXP_SUCCESS` | 0 |
| `DMXP_ERROR_NULL_POINTER` | -1 |
| `DMXP_ERROR_INVALID_ARG` | -2 |
| `DMXP_ERROR_CHANNEL_FULL` | -4 |
| `DMXP_ERROR_EMPTY` | -5 |
| `DMXP_ERROR_INTERNAL` | -6 |
| `DMXP_ERROR_TIMEOUT` | -7 |
| `DMXP_ERROR_MESSAGE_TOO_LARGE` | -8 |
| `DMXP_ERROR_CORRUPT` | -9 |
| `DMXP_ERROR_DISCONNECTED` | -10 |
| `DMXP_ERROR_INCOMPATIBLE_VERSION` | -11 |
| `DMXP_ERROR_OUT_OF_MEMORY` | -12 |
| `DMXP_ERROR_NOT_FOUND` | -13 |
| `DMXP_ERROR_BUSY` | -14 |
