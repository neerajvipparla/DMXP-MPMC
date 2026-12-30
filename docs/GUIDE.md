# Guide

Short answers to common tasks. Read [Getting started](GETTING_STARTED.md) first.

- [Start in any order](#start-in-any-order)
- [Wait with a timeout](#wait-with-a-timeout)
- [Handle a full channel](#handle-a-full-channel)
- [Send and receive batches](#send-and-receive-batches)
- [Share the work between several workers](#share-the-work-between-several-workers)
- [Use several channels](#use-several-channels)
- [Send large messages](#send-large-messages)
- [Request and reply](#request-and-reply)
- [Stop cleanly](#stop-cleanly)
- [Notice that all senders are gone](#notice-that-all-senders-are-gone)
- [Keep tests apart](#keep-tests-apart)
- [Choose the channel capacity](#choose-the-channel-capacity)
- [Survive crashes](#survive-crashes)

Each Rust example is a whole program. Each Python example is a whole script.

## Start in any order

A sender creates the channel. A receiver that starts first fails. To avoid that, let the
receiver create the channel too: open a producer and close it at once.

Rust:

```rust
use dmxp_mpmc::MPMC::ChannelBuilder;
use std::time::Duration;

fn main() -> std::io::Result<()> {
    // Creates the channel. The producer is dropped right away.
    drop(ChannelBuilder::new().with_channel_id(1).build_producer()?);

    let consumer = ChannelBuilder::new().with_channel_id(1).build_consumer()?;
    let message = consumer.receive_timeout(Duration::from_millis(100))?;
    println!("{message:?}");
    Ok(())
}
```

Python:

```python
from dmxp import Consumer, Producer

Producer(2).close()  # creates the channel

with Consumer(2) as consumer:
    print(consumer.receive(timeout=0.1))
```

Both print `None` if nothing was sent. A receiver that has done this must be ready to wait
longer than 5 seconds for the first sender. See
[Notice that all senders are gone](#notice-that-all-senders-are-gone).

## Wait with a timeout

Rust:

```rust
use dmxp_mpmc::MPMC::ChannelBuilder;
use std::time::Duration;

fn main() -> std::io::Result<()> {
    let producer = ChannelBuilder::new().with_channel_id(3).build_producer()?;
    let consumer = ChannelBuilder::new().with_channel_id(3).build_consumer()?;
    producer.send("one")?;

    for _ in 0..2 {
        match consumer.receive_timeout(Duration::from_millis(500))? {
            Some(message) => println!("got {}", String::from_utf8_lossy(&message)),
            None => println!("nothing within 500 ms"),
        }
    }
    Ok(())
}
```

Python:

```python
from dmxp import Consumer, Producer

with Producer(4) as producer, Consumer(4) as consumer:
    producer.send("one")

    for _ in range(2):
        received = consumer.receive(timeout=0.5)  # seconds
        if received is None:
            print("nothing within 500 ms")
        else:
            payload, meta = received
            print("got", payload.decode())
```

Both print `got one`, then `nothing within 500 ms`.

To look without waiting, use `consumer.receive()` in Rust and `consumer.receive(timeout=0)` in
Python. In Python, `receive()` with no timeout waits.

## Handle a full channel

A send never waits. If all slots hold unread messages, it fails at once and nothing is sent.
Your program decides: wait and try again, drop the message, or give up.

Rust:

```rust
use dmxp_mpmc::MPMC::{ChannelBuilder, Producer};
use std::io::ErrorKind;
use std::time::{Duration, Instant};

/// Try to send for at most `limit`.
fn send_within(producer: &Producer, message: &[u8], limit: Duration) -> std::io::Result<()> {
    let start = Instant::now();
    loop {
        match producer.send(message) {
            Err(e) if e.kind() == ErrorKind::WouldBlock && start.elapsed() < limit => {
                std::thread::sleep(Duration::from_millis(1));
            }
            result => return result,
        }
    }
}

fn main() -> std::io::Result<()> {
    // A channel with 4 slots, and nobody receiving.
    let producer = ChannelBuilder::new()
        .with_channel_id(5)
        .with_capacity(4)
        .build_producer()?;
    for n in 1..=5 {
        match send_within(&producer, b"work", Duration::from_millis(100)) {
            Ok(()) => println!("{n}: sent"),
            Err(e) if e.kind() == ErrorKind::WouldBlock => println!("{n}: still full"),
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
```

Python:

```python
import time

import dmxp


def send_within(producer, message, limit):
    """Try to send for at most `limit` seconds."""
    end = time.monotonic() + limit
    while True:
        try:
            producer.send(message)
            return
        except dmxp.DMXPError as e:
            if e.code != dmxp.ERROR_CHANNEL_FULL or time.monotonic() >= end:
                raise
        time.sleep(0.001)


# A channel with 4 slots, and nobody receiving.
with dmxp.Producer(6, capacity=4) as producer:
    for n in range(1, 6):
        try:
            send_within(producer, b"work", 0.1)
            print(f"{n}: sent")
        except dmxp.DMXPError as e:
            if e.code != dmxp.ERROR_CHANNEL_FULL:
                raise
            print(f"{n}: still full")
```

On a new channel, both print `1: sent` to `4: sent`, then `5: still full`. Run one again and
all five are `still full`, because the messages are still there.

## Send and receive batches

`send_batch` sends all of the messages or none of them. They arrive one by one, in order.
There is no batch receive: call `receive` until there is nothing more.

If the channel has no room for the whole batch, the call fails like a full channel. A batch
with more messages than the channel has slots can never be sent. If the sender is killed
during the call, the first part of the batch can still arrive.

Rust:

```rust
use dmxp_mpmc::MPMC::ChannelBuilder;

fn main() -> std::io::Result<()> {
    let producer = ChannelBuilder::new().with_channel_id(8).build_producer()?;
    let consumer = ChannelBuilder::new().with_channel_id(8).build_consumer()?;

    let batch: [&[u8]; 3] = [b"a", b"b", b"c"];
    producer.send_batch(&batch)?;

    while let Some(message) = consumer.receive()? {
        println!("{}", String::from_utf8_lossy(&message));
    }
    Ok(())
}
```

Python:

```python
from dmxp import Consumer, Producer

with Producer(9) as producer, Consumer(9) as consumer:
    producer.send_batch([b"a", b"b", b"c"])

    while (received := consumer.receive(timeout=0)) is not None:
        print(received[0].decode())
```

Both print `a`, `b`, `c`.

## Share the work between several workers

Open a consumer in each worker, on the same channel. Each message goes to exactly one of them.
Messages are taken in the order in which they were sent, but workers can finish them in
another order.

The workers can be threads or separate programs. Here they are threads. Each one stops when it
gets an empty message.

Rust:

```rust
use dmxp_mpmc::MPMC::ChannelBuilder;
use std::thread;

fn main() -> std::io::Result<()> {
    let producer = ChannelBuilder::new().with_channel_id(10).build_producer()?;
    let consumer = ChannelBuilder::new().with_channel_id(10).build_consumer()?;

    let workers: Vec<_> = (0..3)
        .map(|_| {
            let consumer = consumer.clone();
            thread::spawn(move || -> std::io::Result<usize> {
                let mut done = 0;
                while !consumer.receive_blocking()?.is_empty() {
                    done += 1; // do the work here
                }
                Ok(done)
            })
        })
        .collect();

    for n in 0..100 {
        producer.send(format!("job {n}"))?;
    }
    for _ in &workers {
        producer.send(b"")?; // one "stop" for each worker
    }

    let mut total = 0;
    for worker in workers {
        total += worker.join().expect("a worker panicked")?;
    }
    println!("{total} jobs done");
    Ok(())
}
```

Python:

```python
import threading

from dmxp import Consumer, Producer

done = []


def work(consumer):
    while True:
        payload, meta = consumer.receive()
        if not payload:
            return
        done.append(payload)  # do the work here


with Producer(11) as producer, Consumer(11) as consumer:
    workers = [threading.Thread(target=work, args=(consumer,)) for _ in range(3)]
    for worker in workers:
        worker.start()

    for n in range(100):
        producer.send(f"job {n}")
    for worker in workers:
        producer.send(b"")  # one "stop" for each worker

    for worker in workers:
        worker.join()

print(len(done), "jobs done")
```

Both print `100 jobs done`. With workers in separate programs, send one "stop" for each
running worker.

## Use several channels

A channel is a number from 0 to 255. Use one for each kind of message. All programs must agree
on the numbers.

There is no call that waits on several channels at once. Use one thread for each channel, or
look at them in turn, as here.

Rust:

```rust
use dmxp_mpmc::MPMC::{ChannelBuilder, Consumer};
use std::time::Duration;

const ORDERS: u32 = 12;
const LOGS: u32 = 13;

fn consumer(channel: u32) -> std::io::Result<Consumer> {
    ChannelBuilder::new().with_channel_id(channel).build_consumer()
}

fn main() -> std::io::Result<()> {
    ChannelBuilder::new().with_channel_id(ORDERS).build_producer()?.send("order 1")?;
    ChannelBuilder::new().with_channel_id(LOGS).build_producer()?.send("started")?;

    let channels = [("orders", consumer(ORDERS)?), ("logs", consumer(LOGS)?)];
    let mut idle = 0;
    while idle < 10 {
        let mut got_any = false;
        for (name, consumer) in &channels {
            if let Some(message) = consumer.receive()? {
                println!("{name}: {}", String::from_utf8_lossy(&message));
                got_any = true;
            }
        }
        if got_any {
            idle = 0;
        } else {
            idle += 1;
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    Ok(())
}
```

Python:

```python
import time

import dmxp

ORDERS, LOGS = 14, 15

with dmxp.Producer(ORDERS) as orders, dmxp.Producer(LOGS) as logs:
    orders.send("order 1")
    logs.send("started")

channels = {"orders": dmxp.Consumer(ORDERS), "logs": dmxp.Consumer(LOGS)}
idle = 0
while idle < 10:
    got_any = False
    for name, consumer in channels.items():
        if (received := consumer.receive(timeout=0)) is not None:
            print(f"{name}: {received[0].decode()}")
            got_any = True
    if got_any:
        idle = 0
    else:
        idle += 1
        time.sleep(0.01)

print(dmxp.list_channels())
```

Both print `orders: order 1` and `logs: started`. The Python script then prints the channels of
the region, which include 14 and 15.

## Send large messages

Send them like any other message. A message over 921 bytes goes to a separate shared-memory
store, by itself.

- One message can be at most 33,554,048 bytes (32 MB minus 384).
- Unread large messages can use 1 GB per region. Only Rust can change that, with
  `with_max_store_chunks`, when the region is created. When the store is full, a send fails
  with `out of shared memory` until receivers catch up.
- Memory is freed in blocks of 32 MB, once every message in a block was read.
- In a container, give `/dev/shm` enough room. See [Containers](OPERATIONS.md#containers).

Rust:

```rust
use dmxp_mpmc::MPMC::ChannelBuilder;
use dmxp_mpmc::DmxpError;

fn main() -> std::io::Result<()> {
    let producer = ChannelBuilder::new().with_channel_id(16).build_producer()?;
    let consumer = ChannelBuilder::new().with_channel_id(16).build_consumer()?;

    producer.send(vec![7u8; 5_000_000])?;
    if let Some(message) = consumer.receive()? {
        println!("got {} bytes", message.len());
    }

    let error = producer.send(vec![0u8; 40_000_000]).unwrap_err();
    match DmxpError::from_io(&error) {
        Some(DmxpError::MessageTooLarge { size, max }) => println!("{size} is over {max}"),
        _ => return Err(error),
    }
    Ok(())
}
```

Python:

```python
import dmxp

with dmxp.Producer(17) as producer, dmxp.Consumer(17) as consumer:
    producer.send(bytes(5_000_000))
    payload, meta = consumer.receive()
    print("got", len(payload), "bytes")

    try:
        producer.send(bytes(40_000_000))
    except dmxp.DMXPError as e:
        print(e)
```

Both print `got 5000000 bytes`. Then Rust prints `40000000 is over 33554048`, and Python prints
`message is 40000000 bytes; the maximum is 33554048 (error -8)`.

## Request and reply

A channel goes one way. Use one channel for requests and another for replies.

Start the server first. Put an ID in each request, and copy it into the reply, so that the
client can skip an old reply that was meant for an earlier run. This works with one client at a
time: a reply goes to whichever client takes it first. For several clients, give each its own
reply channel.

Rust, `server.rs`:

```rust
use dmxp_mpmc::MPMC::ChannelBuilder;

const REQUESTS: u32 = 20;
const REPLIES: u32 = 21;

fn main() -> std::io::Result<()> {
    let replies = ChannelBuilder::new().with_channel_id(REPLIES).build_producer()?;
    // Create the request channel. See "Start in any order".
    drop(ChannelBuilder::new().with_channel_id(REQUESTS).build_producer()?);
    let requests = ChannelBuilder::new()
        .with_channel_id(REQUESTS)
        .with_disconnect_after(None) // wait for clients forever
        .build_consumer()?;

    println!("serving");
    loop {
        let request = String::from_utf8_lossy(&requests.receive_blocking()?).into_owned();
        let (id, text) = request.split_once(' ').unwrap_or((request.as_str(), ""));
        replies.send(format!("{id} {}", text.to_uppercase()))?;
    }
}
```

Rust, `client.rs`:

```rust
use dmxp_mpmc::MPMC::ChannelBuilder;
use std::time::Duration;

const REQUESTS: u32 = 20;
const REPLIES: u32 = 21;

fn main() -> std::io::Result<()> {
    let requests = ChannelBuilder::new().with_channel_id(REQUESTS).build_producer()?;
    let replies = ChannelBuilder::new().with_channel_id(REPLIES).build_consumer()?;

    let id = std::process::id().to_string();
    requests.send(format!("{id} hello"))?;

    while let Some(reply) = replies.receive_timeout(Duration::from_secs(2))? {
        let reply = String::from_utf8_lossy(&reply);
        if let Some((reply_id, text)) = reply.split_once(' ') {
            if reply_id == id {
                println!("reply: {text}");
                return Ok(());
            }
        }
    }
    println!("no reply");
    Ok(())
}
```

Python, `server.py`:

```python
import dmxp

REQUESTS, REPLIES = 22, 23

replies = dmxp.Producer(REPLIES)
dmxp.Producer(REQUESTS).close()  # create the request channel
requests = dmxp.Consumer(REQUESTS)

print("serving", flush=True)
while True:
    # receive() without a timeout would give up when there is no client.
    if (received := requests.receive(timeout=60)) is None:
        continue
    request_id, _, text = received[0].decode().partition(" ")
    replies.send(f"{request_id} {text.upper()}")
```

Python, `client.py`:

```python
import os

import dmxp

REQUESTS, REPLIES = 22, 23

with dmxp.Producer(REQUESTS) as requests, dmxp.Consumer(REPLIES) as replies:
    request_id = str(os.getpid())
    requests.send(f"{request_id} hello")

    while (received := replies.receive(timeout=2)) is not None:
        reply_id, _, text = received[0].decode().partition(" ")
        if reply_id == request_id:
            print("reply:", text)
            break
    else:
        print("no reply")
```

The client prints `reply: HELLO`. Stop the server with Ctrl-C.

## Stop cleanly

Don't wait forever. Wait in short steps and check whether you should stop. A program that
stops between two receives loses nothing. A program that is killed while it receives loses that
message.

Rust, with the `ctrlc` crate (`cargo add ctrlc --features termination`, so that it also
handles `SIGTERM`):

```rust
use dmxp_mpmc::MPMC::ChannelBuilder;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

fn main() -> std::io::Result<()> {
    drop(ChannelBuilder::new().with_channel_id(24).build_producer()?);
    let consumer = ChannelBuilder::new().with_channel_id(24).build_consumer()?;

    let stop = Arc::new(AtomicBool::new(false));
    let flag = stop.clone();
    ctrlc::set_handler(move || flag.store(true, Ordering::SeqCst)).expect("signal handler");

    println!("waiting");
    while !stop.load(Ordering::SeqCst) {
        if let Some(message) = consumer.receive_timeout(Duration::from_millis(200))? {
            println!("got {} bytes", message.len());
        }
    }
    println!("stopped");
    Ok(())
}
```

Python:

```python
import signal

import dmxp

stop = False


def request_stop(signum, frame):
    global stop
    stop = True


signal.signal(signal.SIGINT, request_stop)
signal.signal(signal.SIGTERM, request_stop)

dmxp.Producer(25).close()  # creates the channel
with dmxp.Consumer(25) as consumer:
    print("waiting", flush=True)
    while not stop:
        if (received := consumer.receive(timeout=0.2)) is not None:
            print("got", len(received[0]), "bytes")
print("stopped")
```

Press Ctrl-C. Both print `stopped`.

Without a handler, Ctrl-C raises `KeyboardInterrupt` in a waiting Python `receive`. That also
ends the program, but a message that arrives at that very moment can be lost.

## Notice that all senders are gone

A blocking receive fails when the channel is empty and no live program has had a producer for
it for 5 seconds. This covers senders that closed and senders that crashed. A sender that is
paused, for example in a debugger, still counts.

The consumer stays usable. Call again to wait for a new sender.

- A timed receive does not report this. It only says that nothing came.
- A program that holds a producer for the channel counts as a sender, also in the receiver
  itself.
- Rust can change the 5 seconds with `with_disconnect_after`; `None` waits forever. Python
  can't.

Rust:

```rust
use dmxp_mpmc::MPMC::ChannelBuilder;
use dmxp_mpmc::DmxpError;
use std::time::{Duration, Instant};

fn main() -> std::io::Result<()> {
    let producer = ChannelBuilder::new().with_channel_id(26).build_producer()?;
    let consumer = ChannelBuilder::new()
        .with_channel_id(26)
        .with_disconnect_after(Some(Duration::from_secs(1)))
        .build_consumer()?;
    producer.send("last one")?;
    drop(producer);

    let start = Instant::now();
    loop {
        match consumer.receive_blocking() {
            Ok(message) => println!("got {}", String::from_utf8_lossy(&message)),
            Err(e) if DmxpError::from_io(&e) == Some(&DmxpError::Disconnected) => {
                println!("no senders after {} s", start.elapsed().as_secs());
                return Ok(());
            }
            Err(e) => return Err(e),
        }
    }
}
```

Python:

```python
import time

import dmxp

producer = dmxp.Producer(27)
consumer = dmxp.Consumer(27)
producer.send("last one")
producer.close()

start = time.monotonic()
while True:
    try:
        payload, meta = consumer.receive()
        print("got", payload.decode())
    except dmxp.DMXPError as e:
        if e.code != dmxp.ERROR_DISCONNECTED:
            raise
        print(f"no senders after {int(time.monotonic() - start)} s")
        break
```

Rust prints `got last one` and `no senders after 1 s`. Python prints `got last one` and
`no senders after 5 s`.

## Keep tests apart

Programs share messages only if they use the same region. Give each test run a region of its
own, and reset it at the end. A name is 1 to 40 bytes.

The easy way is the environment variable, which needs no code change:

```sh
DMXP_REGION=test-1 cargo test
```

Tests that run at the same time and use the same channel numbers need different regions. In
Rust, name the region in the code:

```rust
use dmxp_mpmc::Core::region::Region;
use dmxp_mpmc::MPMC::ChannelBuilder;

fn main() -> std::io::Result<()> {
    let region = "docs-example";
    let producer = ChannelBuilder::new()
        .with_region(region)
        .with_channel_id(1)
        .build_producer()?;
    let consumer = ChannelBuilder::new()
        .with_region(region)
        .with_channel_id(1)
        .build_consumer()?;

    producer.send("test")?;
    assert_eq!(consumer.receive()?.as_deref(), Some(&b"test"[..]));

    // Close every handle, then delete the region.
    drop((producer, consumer));
    Region::reset(region, false)?;
    println!("passed");
    Ok(())
}
```

Python has no call that names or resets a region. Set the variable before you open the first
handle:

```python
import os

region = f"docs-test-{os.getpid()}"
os.environ["DMXP_REGION"] = region

import dmxp

with dmxp.Producer(1) as producer, dmxp.Consumer(1) as consumer:
    producer.send("test")
    assert consumer.receive(timeout=1)[0] == b"test"
    print("passed in region", region)
```

The region stays after the script ends. To delete it, run `reset_region` with the name that the
script printed (see [Resetting a region](OPERATIONS.md#resetting-a-region)).

## Choose the channel capacity

The capacity is the number of unread messages a channel can hold. It must be a power of two, at
least 2. The default is 1024.

It is set when the channel is created. A producer that opens an existing channel gets the
capacity that the channel has, whatever it asked for. To make it larger, [grow](#grow-a-channel)
the channel. To make it smaller, reset the region, or remove the channel from Rust.

- A small capacity makes senders see sooner that receivers are behind.
- A large capacity takes longer bursts.
- Each slot takes 1088 bytes of the region, used or not.

| Capacity | Memory |
|---|---|
| 64 | 68 KB |
| 1024 (default) | 1.1 MB |
| 16384 | 17 MB |
| 65536 | 68 MB |

A large message takes one slot, and its data is in the store, so large messages can fill the
store before they fill the channel. See [Memory](OPERATIONS.md#memory) for region sizes.

Rust: `ChannelBuilder::new().with_capacity(4096)`. Python: `Producer(1, capacity=4096)`.

### Grow a channel

A channel can get more slots while programs send and receive. No message is lost or reordered,
and nobody has to open it again.

```sh
DMXP_REGION=myname cargo run --release --example grow_channel -- 1 4096
```

Python: `dmxp.grow_channel(1, 4096)`. C: `dmxp_channel_grow(1, 4096, &capacity)`. Rust:
`SharedMemoryAllocator::attach(0)?.grow_channel(1, 4096)?`.

The call gives the channel at least that many slots and returns the number it has afterwards.
If it is large enough already, nothing changes.

- A bigger channel only buys time if nobody receives. It fills up too.
- The next growth has to wait until every message from before the last one was received, also
  by a receiver that is paused in the middle of it. Until then the call fails with `ERROR_BUSY`
  in C and Python, and `GrowthPending` in Rust.
- The old slots' memory stays taken until the channel is removed or the region is reset.
- The region does not grow. It needs room for the new slots.
- Sends wait while the channel changes over, usually for less than a millisecond. If the program
  that grows it is paused at that moment, even a send that normally never waits can take up to 10
  seconds, and then fails with a timeout. Nothing was sent then, so it can be repeated. The same
  can happen to a receive that finds the channel empty. If the program died, the next send or
  receive that needs the new slots finishes the growth.

## Survive crashes

What DMXP can lose:

| Event | Lost |
|---|---|
| A receiver crashes while receiving | That message. |
| A receiver crashes after receiving, while working on it | The message is no longer in the channel, so the work is lost too. |
| A sender crashes during `send` | That message never arrives. Part of a batch may arrive. |
| A program exits or is stopped between calls | Nothing. Unread messages stay. |
| The machine reboots, or the region is reset | Everything. |

A successful `send` means that the message is in the channel. It does not mean that anyone has
received or processed it.

DMXP has no acknowledgements and does not send a message again. If your work must not be lost,
your application has to do that:

1. The sender keeps each message until the receiver confirms it, on a second channel.
2. If no confirmation comes in time, the sender sends it again.
3. The receiver confirms after it has finished the work.

A message can then be handled twice, for example when the receiver crashes after the work and
before the confirmation. So the work must be safe to repeat, or the receiver must remember
which IDs it has done. If the messages must survive a reboot, the sender must keep them on
disk.

`message_id` in the metadata is not unique between producers, so put your own ID in the
message.

`worker.py`:

```python
import dmxp

JOBS, DONE = 28, 29

done = dmxp.Producer(DONE)
dmxp.Producer(JOBS).close()  # creates the channel
jobs = dmxp.Consumer(JOBS)

print("working", flush=True)
while True:
    if (received := jobs.receive(timeout=60)) is None:
        continue
    job_id, _, job = received[0].decode().partition(" ")
    print("doing", job_id, job, flush=True)  # must be safe to repeat
    done.send(job_id)  # only after the work is finished
```

`boss.py`:

```python
import os

import dmxp

JOBS, DONE = 28, 29

dmxp.Producer(DONE).close()  # creates the channel

with dmxp.Producer(JOBS) as jobs, dmxp.Consumer(DONE) as done:
    for number, job in enumerate(["resize", "upload"]):
        job_id = f"{os.getpid()}-{number}"
        while True:
            jobs.send(f"{job_id} {job}")
            received = done.receive(timeout=2)
            while received is not None and received[0].decode() != job_id:
                received = done.receive(timeout=2)  # an old confirmation
            if received is not None:
                print("confirmed", job)
                break
            print("no confirmation, sending again:", job)
```

Start `worker.py`, then `boss.py`. The boss prints `confirmed resize` and `confirmed upload`.
If the worker is not running, the boss sends again every 2 seconds, and the copies wait in the
channel. A real program should limit the retries and handle a
[full channel](#handle-a-full-channel).

Rust programs can count what a crash cost on each channel:

```rust
use dmxp_mpmc::Core::region::{Region, RegionName};
use dmxp_mpmc::MPMC::ChannelBuilder;

fn main() -> std::io::Result<()> {
    drop(ChannelBuilder::new().with_channel_id(30).build_producer()?);

    let region = Region::open_named(&RegionName::from_env()?, None)?;
    if let Some(counters) = region.channel_counters(30) {
        println!("lost messages: {}", counters.lost_messages);
    }
    Ok(())
}
```

On a new channel it prints `lost messages: 0`.
