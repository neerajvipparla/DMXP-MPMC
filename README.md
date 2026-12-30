# DMXP

DMXP is a message queue that lives in shared memory, so programs on one machine can pass messages to each other without a server.
It is a Rust library (`dmxp-mpmc`) with a C interface and a Python package (`dmxp`); any number of processes can send and receive on the same channel.

It is a beta. See [Limits](#limits) before you use it.

## When to use it

Use it when:

- the programs run on the same machine and trust each other;
- you want a queue between them without running a broker;
- losing the message that a crashing receiver was handling is acceptable.

Do not use it when:

- you need messages to reach another machine;
- every message must be processed, even if a receiver crashes;
- messages must survive a reboot;
- every receiver must get its own copy (each message goes to one receiver).

## Install

```sh
cargo add dmxp-mpmc   # Rust
pip install dmxp      # Python
```

If pip finds no `dmxp` for your system, build it from source.

To build from source, or to use DMXP from C, clone both repositories side by side:

```sh
git clone https://github.com/neerajvipparla/DMXP-MPMC
git clone https://github.com/neerajvipparla/stable-fragmented-buffer
cd DMXP-MPMC
cargo build --release
pip install ./python   # needs pip 21.3 or later
```

The C library is `target/release/libdmxp_mpmc.so` (`.dylib` on macOS). The header is [include/dmxp.h](include/dmxp.h).

## Rust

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

`send` does not wait. If the channel is full it fails with `WouldBlock`; try again later.

## Python

```python
from dmxp import Consumer, Producer

with Producer(7) as producer, Consumer(7) as consumer:
    producer.send(b"hello")
    payload, meta = consumer.receive()
    print(payload.decode())
```

More in [python/README.md](python/README.md).

## Concepts

- **Region**: one block of shared memory with up to 256 channels. The default one is 128 MB, or less in a container with little shared memory. The environment variables `DMXP_REGION` and `DMXP_REGION_SIZE` choose another name and size.
- **Channel**: a queue with a number of slots, 1024 by default, which can be [grown](docs/GUIDE.md#grow-a-channel) while in use. Its ID is 0 to 255. Messages are taken in the order in which they were sent.
- **Large messages**: a message over 921 bytes is kept in a separate shared-memory store.

## When a process crashes

The other processes carry on. DMXP notices dead processes by itself and repairs what they left.

- A sender dies while sending: that message never arrives. Part of a batch may arrive.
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

Measured on an Apple M5 that was busy with other work, so the figures are approximate. Not measured on Linux.

| Case | Result |
|---|---|
| Send and receive one 64-byte message, no contention | about 50 ns |
| 64-byte messages, 1 producer, 1 consumer | about 10 million per second |
| 64-byte messages, 4 producers, 4 consumers | about 6.5 million per second |
| 4 KB messages, 1 producer, 1 consumer | about 2 million per second |

To measure your machine: `cargo bench --bench queue`. It deletes the region it uses (`DMXP_REGION`, or the default), so stop other DMXP programs first.

## Documentation

- [Getting started](docs/GETTING_STARTED.md): from nothing to two programs that exchange messages
- [Guide](docs/GUIDE.md): common tasks, with examples
- [API reference](docs/API.md)
- [Troubleshooting](docs/TROUBLESHOOTING.md)
- [Operations](docs/OPERATIONS.md): settings, files, upgrading, errors, containers
- [Using DMXP from C and other languages](docs/BUILDING_CONSUMERS.md)
- [Architecture](docs/ARCHITECTURE.md)
- [Memory layout](docs/MEMORY_LAYOUT.md)
- [Terminal monitor](docs/TUI_DEMO_GUIDE.md)

## Licence

MIT OR Apache-2.0, at your choice.
