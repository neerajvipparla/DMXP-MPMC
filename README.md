# DMXP

DMXP is a message queue in shared memory: programs on one machine pass messages to each other, with no server between them.

[![CI](https://github.com/neerajvipparla/DMXP-MPMC/actions/workflows/ci.yml/badge.svg)](https://github.com/neerajvipparla/DMXP-MPMC/actions/workflows/ci.yml)
[![Licence](https://img.shields.io/badge/licence-MIT%20OR%20Apache--2.0-blue)](#licence)

It is a Rust library (`dmxp-mpmc`) with a C interface and a Python package (`dmxp`). Any number of processes can send and receive on the same channel, and each message goes to one receiver. It is a beta: read the [limits](#limits) before you use it.

<img src="docs/diagrams/overview.svg" width="100%" alt="Programs in Rust, C or Go, and Python each load the DMXP library and map the same region of shared memory; there is no server. The region holds, in this order, the header and channel table, the process table, the claim cells, the recovery log, a reserved area and the channel rings. Messages over 921 bytes are kept in a separate shared-memory store made of a control file and 32 MB chunks, and the ring slot holds a handle to them. Lock files outside the region show which processes are alive.">

## Try it

Nothing is published to crates.io or PyPI yet, so you build from source. You need Linux or macOS and [Rust](https://rustup.rs) 1.83 or later. Clone both repositories side by side; DMXP does not build without [stable-fragmented-buffer](https://github.com/neerajvipparla/stable-fragmented-buffer) next to it.

```sh
git clone https://github.com/neerajvipparla/DMXP-MPMC
git clone https://github.com/neerajvipparla/stable-fragmented-buffer
```

### Rust

From the folder that holds both:

```sh
cargo new hello-dmxp
cd hello-dmxp
cargo add dmxp-mpmc --path ../DMXP-MPMC
```

Put this in `src/main.rs` and run `cargo run --release`:

```rust
use dmxp_mpmc::MPMC::ChannelBuilder;
use std::time::Duration;

fn main() -> std::io::Result<()> {
    // Creates the region and the channel if they don't exist.
    let producer = ChannelBuilder::new().with_channel_id(7).build_producer()?;
    producer.send(b"hello")?;

    // Usually another process.
    let consumer = ChannelBuilder::new().with_channel_id(7).build_consumer()?;
    if let Some(message) = consumer.receive_timeout(Duration::from_secs(1))? {
        println!("{}", String::from_utf8_lossy(&message));
    }
    Ok(())
}
```

It prints `hello`. `send` does not wait for room: if the channel is full it fails with `WouldBlock`.

### Python

Python 3.9 or later. From the folder that holds both:

```sh
python3 -m venv venv
. venv/bin/activate
pip install --upgrade pip   # pip 21.3 or later
pip install ./DMXP-MPMC/python
```

```python
from dmxp import Consumer, Producer

with Producer(7) as producer, Consumer(7) as consumer:
    producer.send(b"hello")
    payload, meta = consumer.receive()
    print(payload.decode())
```

More in [python/README.md](python/README.md).

### C and other languages

Run `cargo build --release` in `DMXP-MPMC`. The library is `target/release/libdmxp_mpmc.so` (`.dylib` on macOS), and the header is [include/dmxp.h](include/dmxp.h). See [Using DMXP from C and other languages](docs/BUILDING_CONSUMERS.md).

## When to use it

Use it when:

- the programs run on the same machine and trust each other;
- you want a queue between them without running a broker;
- losing the message that a crashing receiver was handling is acceptable.

Do not use it when:

- you need messages to reach another machine;
- every message must be processed, even if a receiver crashes;
- messages must survive a reboot;
- every receiver must get its own copy.

## How it works

- **Region**: one block of shared memory with up to 256 channels, 128 MB by default (less in a container with little shared memory). `DMXP_REGION` and `DMXP_REGION_SIZE` choose another name and size.
- **Channel**: a ring of slots, 1024 by default, with an ID from 0 to 255. Messages are taken in the order in which they were sent. A channel can be [grown](docs/GUIDE.md#grow-a-channel) while in use.
- **Large messages**: a message over 921 bytes is copied into a separate shared-memory store, and its slot holds a handle.

A sender says in its claim cell which slot it is about to take, takes it by moving `tail`, writes it and publishes it. A receiver does the same with `head`, copies the message out and releases the slot. No lock is taken on this path.

<img src="docs/diagrams/message.svg" width="100%" alt="The life of one message in a channel ring, drawn with 8 slots. Head is 10 and tail is 13: positions 10 to 12 hold unread messages with sequence numbers 11 to 13, and the other slots are free. The message being followed goes to position 13 in slot 5. To send, a thread writes its claim cell, moves tail to 14, writes the slot, sets the sequence to 14, then clears the claim cell and wakes a sleeping receiver. To receive it, a thread writes its claim cell, moves head to 14, copies the message out, sets the sequence to 21, then clears the claim cell. A message of up to 921 bytes is in the slot; a larger one is copied to the store first and the slot holds a 24-byte handle.">

[Architecture](docs/ARCHITECTURE.md) has the rest.

## When a process crashes

The other processes carry on. DMXP notices dead processes by itself and repairs what they left.

<img src="docs/diagrams/recovery.svg" width="100%" alt="A process dies and the kernel releases the lock on its lease file. Another process can then take that lock, so it knows the owner is dead, and under admin.lock it repairs the slots the dead process had claimed. A slot claimed for sending but not published gets a skip marker, so receivers pass over it. A slot claimed for receiving but not released is freed and one lost message is counted. Each repair is written to the recovery log first, so another process can finish it.">

- A sender dies while sending: that message does not arrive, unless it was already published. Part of a batch may arrive.
- A receiver dies while receiving: that message is lost and counted.
- Messages that nobody had taken yet stay in the channel.
- A blocking receive on an empty channel with no live producer fails with `Disconnected` after 5 seconds.
- A paused process (debugger, `SIGSTOP`) counts as alive, so a channel can wait for it.

## Limits

- One machine only. Linux and macOS.
- Delivery is at most once: a message is lost if its receiver crashes while receiving it.
- Messages live in memory: they survive programs restarting, but not a reboot.
- Every process that shares a region must be trusted, and they must run as the same user.
- Large messages are limited to 1 GB per region by default, and only Rust can change that. One message is at most 32 MB minus 384 bytes.
- After `fork()`, the child must open its own handles.
- It is a beta: the memory layout can change between versions, and all processes sharing a region must run the same version.
- At most 128 processes and 1024 threads per region.

## Speed

Measured on an Apple M5 (10 cores, macOS) with other programs running, so the figures are approximate. Median of 3 runs; [full results](docs/benchmark/main-macos-arm64-2b3a4f4.txt). Not measured on Linux.

| Case | Result |
|---|---|
| Send and receive one 64-byte message, one thread | 44 ns |
| 64-byte messages, 1 producer and 1 consumer process | 10.8 million per second |
| 64-byte messages, 4 producer and 4 consumer threads | 6.4 million per second |
| 4 KB messages, 1 producer and 1 consumer process | 2.7 million per second |

To measure your machine: `cargo bench --bench queue`. It deletes the region it uses (`DMXP_REGION`, or the default), so stop other DMXP programs first.

## Documentation

- [Getting started](docs/GETTING_STARTED.md): from nothing to two programs that exchange messages
- [Guide](docs/GUIDE.md): common tasks, with examples
- [API reference](docs/API.md)
- [Troubleshooting](docs/TROUBLESHOOTING.md)
- [Operations](docs/OPERATIONS.md): settings, files, upgrading, errors, containers
- [Using DMXP from C and other languages](docs/BUILDING_CONSUMERS.md)
- [Architecture](docs/ARCHITECTURE.md) and [memory layout](docs/MEMORY_LAYOUT.md)
- [Terminal monitor](docs/TUI_DEMO_GUIDE.md), and [DMXP-WebUI](https://github.com/neerajvipparla/DMXP-WebUI), a web page that shows a region

## Licence

[MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your choice.
