# Memory layout, version 4

This is for people who work on DMXP or inspect a region. It is not a way to write your own
client: a process that only reads and writes these bytes takes no lease and no claim cells, so
crash recovery cannot see it. Use the Rust library or the [C interface](../include/dmxp.h).

The source is [layout.rs](../src/MPMC/Buffer/layout.rs), which checks these offsets at compile
time. All numbers are decimal bytes. All processes are on one machine, so byte order is the
machine's (x86-64 and arm64 are little-endian).

## Region

| Offset | Size | Contents |
|---:|---:|---|
| 0 | 98,432 | `GlobalHeader`: 128 bytes of fields, then 256 `ChannelEntry` |
| 98,432 | 16,384 | 128 `ProcessEntry` |
| 114,816 | 131,072 | 1,024 `ClaimCell` |
| 245,888 | 128 | `RecoveryLog` |
| 246,016 | 896 | reserved, zero |
| 246,912 | 32,768 | 256 `ChannelInfo` |
| 279,680 | rest | channel bands: arrays of `Slot` |

A band is `capacity * 1088` bytes rounded up to 128. Capacity is a power of two, at least 2.

## GlobalHeader

| Offset | Type | Field |
|---:|---|---|
| 0 | u64 | `magic` = `0x444D58505F4D454D` |
| 8 | u32 | `version` = 4 |
| 12 | u32 | `max_channels` |
| 16 | u32 | `channel_count` |
| 20 | atomic u32 | `state`: 0 empty, 1 initialising, 2 ready, 3 retired (reset) |
| 24 | u64 | `region_id` |
| 32 | u64 | `region_size` |
| 40 | u32 | `process_table_offset` |
| 44 | u32 | `process_table_len` |
| 48 | u32 | `claim_table_offset` |
| 52 | u32 | `claim_table_len` |
| 56 | u64 | `data_offset` |
| 64 | atomic u32 | `next_producer_number` |
| 68 | u32 | reserved |
| 72 | u64 | `admin_lock_dev` |
| 80 | u64 | `admin_lock_ino` |
| 88 | 40 bytes | `name`, padded with zeros |
| 128 | 256 × 384 | `channels` |

## ChannelEntry (384 bytes)

| Offset | Type | Field |
|---:|---|---|
| 0 | u32 | `channel_id` |
| 4 | u32 | `flags` |
| 8 | u64 | `capacity` in slots |
| 16 | u64 | `band_offset` from the start of the region |
| 24 | atomic u32 | `signal`, the word that receivers sleep on |
| 28 | atomic u32 | `waiters` |
| 32 | 96 bytes | `ext` (below) |
| 128 | atomic u64, in 128 bytes | `tail`: position in the low 56 bits, then 7 bits of `growths`, then 1 bit "sealed" |
| 256 | atomic u64, in 128 bytes | `head` |

`ext`, with offsets from the start of the entry:

| Offset | Type | Field |
|---:|---|---|
| 32 | atomic u32 | `state`: 0 free, 1 initialising, 2 active |
| 36 | atomic u32 | `delivery_mode` (only 0, at most once, is used) |
| 40 | atomic u32 | `max_attempts` (unused) |
| 44 | atomic u32 | `dead_letter_channel` (unused) |
| 48 | atomic u64 | `ack_timeout_ms` (unused) |
| 56 | atomic u32 | `retry_pending` (unused) |
| 60 | atomic u32 | `generation` |
| 64 | atomic u64 | `lost_messages` |
| 72 | atomic u64 | `recovered_slots` |
| 80 | atomic u64 | `corrupt_messages` |
| 88 | atomic u64 | `dead_lettered` (unused) |
| 96 | atomic u64 | `growths`, how often the channel has grown |
| 104 | atomic u64 | `band_start`, the first position in the current ring |
| 112 | atomic u64 | `old_band_offset` |
| 120 | atomic u64 | `old_capacity` |

`capacity` and `band_offset` describe the current ring. If `growths` is not 0, positions before
`band_start` are in the old ring. The slot of a position is `position % capacity` of its ring. See
[growth.rs](../src/Core/region/growth.rs).

## ChannelInfo (128 bytes)

Entry `n` belongs to channel `n`. It is written under `admin.lock` while the channel's `state` is
1 (initialising), and means nothing unless the `state` is 2 (active).

| Offset | Type | Field |
|---:|---|---|
| 0 | u32 | `name_len`: 1 to 64, or 0 if the channel has only a number |
| 4 | u32 | reserved |
| 8 | 64 bytes | `name`: UTF-8, padded with zeros |
| 72 | 32 bytes | `schema`: reserved for message schemas, zero |
| 104 | 3 × u64 | `delivery`: reserved for at-least-once delivery, zero |

A `name_len` above 64, or a `name` that no program could have chosen, counts as no name. A name has
no control characters, no white space at its ends, and isn't only ASCII digits. A new name gets the
highest free channel, from 255 down. If damage gives two channels the same name, the higher one has it.

## Slot (1088 bytes, aligned to 64)

| Offset | Type | Field |
|---:|---|---|
| 0 | atomic u64 | `sequence` |
| 8 | 40 bytes | `MessageMeta` |
| 48 | 1024 bytes | `payload`: the message, or a 24-byte store handle |
| 1072 | 8 bytes | unused (reserved for a delivery owner) |
| 1080 | 8 bytes | unused (reserved for a delivery state) |

`MessageMeta`, with offsets from the start of the slot:

| Offset | Type | Field |
|---:|---|---|
| 8 | u64 | `message_id` |
| 16 | u64 | `timestamp_ns` since the Unix epoch |
| 24 | u32 | `channel_id` |
| 28 | u32 | `message_type` |
| 32 | u32 | `sender_pid` |
| 36 | u16 | `sender_runtime` |
| 38 | u16 | `flags` |
| 40 | u32 | `payload_len` |
| 44 | u8 | `overflow`: 0 in the slot, 1 in the store, 2 skip (sender died) |

## ProcessEntry (128 bytes)

| Offset | Type | Field |
|---:|---|---|
| 0 | atomic u32 | `state`: 0 free, 1 in use |
| 4 | atomic u32 | `pid`, for display only |
| 8 | atomic u64 | `incarnation` |
| 16 | atomic u64 | `lease_dev` |
| 24 | atomic u64 | `lease_ino` |
| 32 | atomic u64 | `started_at_ms` |
| 40 | 24 bytes | reserved |
| 64 | 4 × atomic u64 | `producing`, one bit per channel |
| 96 | 4 × atomic u64 | `consuming`, one bit per channel |

## ClaimCell (128 bytes)

| Offset | Type | Field |
|---:|---|---|
| 0 | atomic u64 | `claim`: kind, channel, count and position in one word |
| 8 | atomic u64 | `owner`, 0 if free |
| 16 | atomic u64 | `operation` |
| 24 | atomic u64 | `held`: messages held for a C caller |
| 32 | atomic u64 | `wait_step` |
| 40 | atomic u32 | `wait_channel` |
| 44 | 84 bytes | padding and reserved |

The protocol is in [claims.rs](../src/Core/region/claims.rs).

## RecoveryLog (128 bytes)

| Offset | Type | Field |
|---:|---|---|
| 0 | atomic u32 | `action`, 0 if no repair is in progress |
| 4 | atomic u32 | `channel` |
| 8 | atomic u64 | `target` |
| 16 | atomic u64 | `owner` |
| 24 | atomic u64 | `lost_messages` |
| 32 | atomic u64 | `recovered_slots` |
| 40 | atomic u64 | `last_sweep_ns` |
| 48 | atomic u64 | `last_search_ns` |
| 56 | atomic u64 | `last_full_search_ns` |
| 64 | atomic u64 | `freed_chunks` |
| 72 | 56 bytes | reserved |

## Large-message store

The store is separate shared memory with its own layout (version 4 of
[stable-fragmented-buffer](https://github.com/neerajvipparla/stable-fragmented-buffer)). It
carries the region's `region_id`, so a store left from an earlier region is refused.
