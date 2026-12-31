# API reference

The public calls in Rust, Python and C. For how to use them, see the [Guide](GUIDE.md).
For what error messages mean, see [Errors](OPERATIONS.md#errors).

## Rust

Crate `dmxp-mpmc`, used as `dmxp_mpmc`. Calls return `std::io::Result`. Get the exact cause
with `DmxpError::from_io(&error)`. Run `cargo doc --open` for more.

### ChannelBuilder

`dmxp_mpmc::MPMC::ChannelBuilder`. Start with `ChannelBuilder::new()`.

| Method | Effect | Default |
|---|---|---|
| `with_channel_id(u32)` | Channel, 0 to 255 | 0 |
| `with_capacity(usize)` | Slots, a power of two, at least 2. Used when the channel is created. | 1024 |
| `with_region(name)` | Region, 1 to 40 bytes | `DMXP_REGION`, else `default` |
| `with_buffer_size(usize)` | Region size in bytes. Used when the region is created. | `DMXP_REGION_SIZE`, else 128 MB (less in a small `/dev/shm`) |
| `with_max_store_chunks(u32)` | 32 MB chunks for large messages. Used when the region is created. | 32 |
| `with_disconnect_after(Option<Duration>)` | When a blocking receive gives up without producers. `None` waits forever. | 5 s |

| Call | Returns | Errors |
|---|---|---|
| `build_producer()` | `Producer`. Creates the region and channel if needed. | `InvalidInput` (region name, size, channel ID, capacity), `OutOfSharedMemory`, `TableFull`, `IncompatibleVersion`, `IncompatibleStore`, `StoreUnusable` |
| `build_consumer()` | `Consumer` | `RegionNotFound` or `ChannelNotFound`, both of kind `NotFound`, and the errors above that apply |

### Producer

Can be cloned and shared between threads. A send never waits.

| Method | Returns | Errors |
|---|---|---|
| `send(message: impl AsRef<[u8]>)` | `()` | `WouldBlock` (full), `MessageTooLarge`, `OutOfSharedMemory` |
| `send_batch(&[&[u8]])` | `()`. All or none. | As `send`. `InvalidInput` if there are more messages than slots. |
| `channel_id()` | `u32` | |

A send can also fail with `RegionReset`, `UsedAfterFork` or `TableFull`.

### Consumer

Can be cloned and shared between threads. Each message goes to one consumer.

| Method | Returns |
|---|---|
| `receive()` | `Option<Vec<u8>>`. `None` if empty. Does not wait. |
| `receive_timeout(Duration)` | `Option<Vec<u8>>`. `None` after the timeout. |
| `receive_blocking()` | `Vec<u8>`. Waits. Fails with `Disconnected` when the producers are gone. |
| `receive_with_meta()` | `Option<(MessageMeta, Vec<u8>)>` |
| `receive_timeout_with_meta(Duration)` | `Option<(MessageMeta, Vec<u8>)>` |
| `receive_blocking_with_meta()` | `(MessageMeta, Vec<u8>)` |
| `peek()` | `Option<(MessageMeta, Vec<u8>)>`. The message stays in the channel. |
| `peek_timeout(Duration)` | The same, waiting. `Duration::MAX` waits forever. |
| `peek_blocking()` | `(MessageMeta, Vec<u8>)`. Ends like `receive_blocking`. |
| `is_disconnected()` | `bool`: empty, and no live producer now |
| `channel_id()` | `u32` |

Receive and peek can fail with `CorruptMessage` or `PayloadMissing` (one message is lost, keep
receiving), `ChannelDamaged`, `RegionReset`, `UsedAfterFork` or `TableFull`. Only the blocking calls fail with
`Disconnected`.

### Errors and metadata

`dmxp_mpmc::DmxpError` variants: `MessageTooLarge { size, max }`, `CorruptMessage`,
`PayloadMissing`, `ChannelDamaged { channel }`, `Disconnected`, `RegionNotFound`, `ChannelNotFound { channel, region }`, `IncompatibleVersion { found, expected }`,
`IncompatibleStore`, `StoreUnusable`, `OutOfSharedMemory`, `TableFull`, `Busy`,
`GrowthPending { channel }`, `UsedAfterFork`, `RegionReset`, `DeliveryModeMismatch`, `StaleDelivery`. The enum is
non-exhaustive, so a `match` needs a `_` arm. A full channel is not a variant: check for
`ErrorKind::WouldBlock`.

`dmxp_mpmc::MPMC::Structs::MessageMeta` fields: `message_id`, `timestamp_ns` (since the Unix
epoch), `channel_id`, `message_type` (1), `sender_pid`, `sender_runtime` (1), `flags` (0),
`payload_len`, `overflow` (1 for a large message).

`message_id` counts up from 0 for each producer that a program opens (clones share the count).
It can have gaps, and it is not unique between producers.

### Regions and channels

| Call | Returns |
|---|---|
| `Core::region::Region::attach(name)` | An open region, or `NotFound` |
| `Region::reset(name, force)` | Deletes the region and its messages. `Busy` if in use, unless `force`. |
| `region.channel_counters(id)` | `Option<ChannelCounters>`: `lost_messages`, `recovered_slots`, `corrupt_messages` |
| `region.channel_count()` | `usize` |
| `Core::alloc::SharedMemoryAllocator::attach(0)` | Access to the channels of the region in `DMXP_REGION` |
| `allocator.list_channels()` | For each channel: `id`, `capacity`, `head`, `tail`, `in_old_ring` (how many of the messages from `head` to `tail` are still in the ring from before the channel last grew) |
| `allocator.remove_channel(id)` | Removes a channel and its messages. `Busy` if it is open. |
| `allocator.grow_channel(id, capacity)` | [Grows](GUIDE.md#grow-a-channel) a channel to at least `capacity` slots while it is in use, and returns the capacity it has now. `InvalidInput`, `ChannelNotFound`, `OutOfSharedMemory`, `GrowthPending`. |

## Python

Module `dmxp`. A failed call raises `dmxp.DMXPError`.

| Call | Returns | Errors |
|---|---|---|
| `Producer(channel_id, capacity=1024)` | A producer. Creates the region and channel if needed. | `ERROR_INVALID_ARG`, `ERROR_OUT_OF_MEMORY`, `ERROR_INCOMPATIBLE_VERSION`, `ERROR_INTERNAL` |
| `producer.send(data)` | `None`. `data` is `str` (sent as UTF-8), `bytes`, `bytearray` or `memoryview`. Does not wait. | `ERROR_CHANNEL_FULL`, `ERROR_MESSAGE_TOO_LARGE`, `ERROR_OUT_OF_MEMORY` |
| `producer.send_batch(messages)` | `None`. All or none. | As `send`. `ERROR_INVALID_ARG` if there are more messages than slots. |
| `Consumer(channel_id)` | A consumer of an existing channel | `ERROR_NOT_FOUND` if the region or channel does not exist, and the errors above that apply |
| `consumer.receive(timeout=None)` | `(bytes, Meta)`, or `None` after `timeout` seconds. 0 does not wait. | `ERROR_DISCONNECTED` (only without a timeout), `ERROR_CORRUPT` |
| `consumer.peek(timeout=0)` | The same. The message stays in the channel. | The same |
| `close()`, `closed`, `with` | Close a producer or consumer. Safe to call twice. | |
| `channel_count()` | Number of channels | `ERROR_NOT_FOUND` if the region does not exist |
| `list_channels()` | List of channel IDs | The same |
| `grow_channel(channel, capacity)` | The capacity the channel has now, at least `capacity`. See [Grow a channel](GUIDE.md#grow-a-channel). | `ERROR_INVALID_ARG`, `ERROR_NOT_FOUND`, `ERROR_OUT_OF_MEMORY`, `ERROR_BUSY` |
| `last_error()` | Text of this thread's last failure in the library | |

A negative number for `channel_id`, `channel`, `capacity` or `timeout` raises `ValueError`. Other types of
`data` raise `TypeError`. A call on a closed handle raises `DMXPError`.

`DMXPError.code` is one of the `ERROR_*` constants, or `None`. The constants have the values of
the [C codes](#result-codes). `Meta` has the fields of `FFIMessageMeta` below.
`MAX_CHANNELS` is 256.

If the channel exists, `capacity` is ignored and not checked. Threads may share a
producer or consumer. After `fork()`, open new ones in the child.

## C

Header [include/dmxp.h](../include/dmxp.h). Link with `-ldmxp_mpmc`. Build and rules:
[BUILDING_CONSUMERS.md](BUILDING_CONSUMERS.md#c).

```c
size_t dmxp_last_error(char *buf, size_t len);
int32_t dmxp_last_error_code(void);
int32_t dmxp_channel_count(void);
int32_t dmxp_list_channels(uint32_t *out_buf, size_t max_count, size_t *out_count);
int32_t dmxp_channel_grow(uint32_t channel_id, uint32_t capacity, uint32_t *capacity_out);

ProducerHandle *dmxp_producer_new(uint32_t channel_id, uint32_t capacity);
int32_t dmxp_producer_send(ProducerHandle *handle, const uint8_t *data, size_t len);
int32_t dmxp_producer_send_batch(ProducerHandle *handle, const uint8_t *const *data_ptrs,
                                 const size_t *data_lens, size_t count);
void dmxp_producer_free(ProducerHandle *handle);

ConsumerHandle *dmxp_consumer_new(uint32_t channel_id);
int32_t dmxp_consumer_receive_ext(ConsumerHandle *handle, int32_t timeout_ms,
                                  uint8_t *out_buf, size_t *out_len, FFIMessageMeta *out_meta);
int32_t dmxp_consumer_receive(ConsumerHandle *handle, bool blocking,
                              uint8_t *out_buf, size_t *out_len);
int32_t dmxp_consumer_peek(ConsumerHandle *handle, uint8_t *out_buf, size_t *out_len,
                           FFIMessageMeta *out_meta);
int32_t dmxp_consumer_peek_timeout(ConsumerHandle *handle, int32_t timeout_ms,
                                   uint8_t *out_buf, size_t *out_len, FFIMessageMeta *out_meta);
int32_t dmxp_consumer_disconnected(ConsumerHandle *handle);
void dmxp_consumer_free(ConsumerHandle *handle);
```

| Function | Returns |
|---|---|
| `dmxp_producer_new`, `dmxp_consumer_new` | A handle, or `NULL`. The reason is in `dmxp_last_error` and `dmxp_last_error_code`. |
| `send`, `send_batch` | `SUCCESS`, `CHANNEL_FULL`, `MESSAGE_TOO_LARGE`, `OUT_OF_MEMORY`, `INVALID_ARG` (batch larger than the channel), `NULL_POINTER`, `INTERNAL` |
| `receive_ext` | `SUCCESS`, `EMPTY` (timeout 0), `TIMEOUT`, `DISCONNECTED` (negative timeout), `INVALID_ARG` (buffer too small), `CORRUPT`, `NULL_POINTER`, `INTERNAL` |
| `receive` | As `receive_ext` with timeout -1 (`blocking`) or 0 |
| `peek`, `peek_timeout` | As `receive_ext`. A negative timeout waits. |
| `consumer_disconnected` | 1, 0, or a negative code |
| `channel_count` | The count, or a negative code |
| `list_channels` | `SUCCESS` or a negative code |
| `channel_grow` | `SUCCESS`, `INVALID_ARG` (capacity), `NOT_FOUND`, `OUT_OF_MEMORY`, `BUSY`, `INCOMPATIBLE_VERSION`, `INTERNAL`. `capacity_out` may be `NULL`, and is written only on success. |
| `last_error` | Length of the whole text |
| `last_error_code` | Code of this thread's last failure, `SUCCESS` if there was none |

The table leaves out the prefix: `CHANNEL_FULL` is `DMXP_ERROR_CHANNEL_FULL`, and `SUCCESS` is
`DMXP_SUCCESS`.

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
