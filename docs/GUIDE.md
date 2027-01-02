# Guide

Short answers to common tasks. Read [Getting started](GETTING_STARTED.md) first.

- [Channel names and numbers](#channel-names-and-numbers)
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
- [Choose the region](#choose-the-region)
- [Choose the channel capacity](#choose-the-channel-capacity)
- [Survive crashes](#survive-crashes)
- [A Python API with a worker](#a-python-api-with-a-worker)
- [Use asyncio in Python](#use-asyncio-in-python)
- [A Go program with a Python model](#a-go-program-with-a-python-model)

Each Rust example is a whole program, and each Python example is a whole script. Go is in the
[API reference](API.md#go) and in some of the sections.

## Channel names and numbers

A channel is where messages wait. You say which one by a name or a number, and programs that
use the same one, in the same region, talk to each other.

- A name is 1 to 64 bytes of UTF-8, with no control characters and no white space at its ends.
- A number is 0 to 255. Text of only digits is a number: `"7"` is channel 7.
- A new name takes the highest free number, starting at 255, and the region remembers it. The
  same name always finds the same channel. A region has 256 channels in total.
- A channel with a name can't be opened by its number to send or receive. The error says its
  name. This stops a program that means "channel 255" from sharing a channel with one that means
  a name.
- Looking after a channel (listing, growing, removing it) works with its name or its number.
- Removing a channel frees its name.

Because opening creates what is missing, **a typo in a name is not an error**. `"job"` instead
of `"jobs"` makes a second channel, and the receiver waits on it without a word. Run
`dmxp status` to see the channels and who uses them. `dmxp doctor` points out channels with
receivers but no sender. Define each name once in your program.

Rust:

```rust
use dmxp::Producer;

fn main() -> std::io::Result<()> {
    let orders = Producer::open("orders")?;
    println!("orders is channel {}", orders.channel_id());
    Ok(())
}
```

## Start in any order

You don't have to do anything. Whoever is first, sender or receiver, creates the region and the
channel. What exists keeps its messages.

```python
from dmxp import Consumer

with Consumer("early") as consumer:
    print(consumer.receive(timeout=0.1))  # None: nothing was sent
```

## Wait with a timeout

A receive waits for ever unless you say otherwise. To wait for a limited time, or not at all:

Rust:

```rust
use dmxp::{Consumer, Producer};
use std::time::Duration;

fn main() -> std::io::Result<()> {
    let producer = Producer::open("timeouts")?;
    let consumer = Consumer::open("timeouts")?;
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

with Producer("timeouts") as producer, Consumer("timeouts") as consumer:
    producer.send("one")

    for _ in range(2):
        message = consumer.receive(timeout=0.5)  # seconds
        if message is None:
            print("nothing within 500 ms")
        else:
            print("got", message.text())
```

Both print `got one`, then `nothing within 500 ms`.

To look without waiting, use `try_receive` (`TryReceive` in Go). In Go, give `ReceiveContext` a
context with a deadline to wait for a limited time.

## Handle a full channel

A channel is full when all its slots hold unread messages. `send` then waits for a receiver to
make room, for up to 5 seconds, and fails with "channel full". Nothing was sent then.

- `try_send` never waits.
- `send_timeout` in Rust, `send(data, timeout=...)` in Python and `SendContext` in Go set your
  own limit. `timeout=None` in Python and `Duration::MAX` in Rust wait for ever.

Rust:

```rust
use dmxp::{ChannelBuilder, DmxpError};
use std::time::Duration;

fn main() -> std::io::Result<()> {
    // A channel with 4 slots, and nobody receiving.
    let producer = ChannelBuilder::new("small").capacity(4).producer()?;
    for n in 1..=5 {
        match producer.send_timeout("work", Duration::from_millis(100)) {
            Ok(()) => println!("{n}: sent"),
            Err(e) if DmxpError::from_io(&e) == Some(&DmxpError::ChannelFull) => {
                println!("{n}: still full");
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
```

Python:

```python
import dmxp

# A channel with 4 slots, and nobody receiving.
with dmxp.Producer("small-py", capacity=4) as producer:
    for n in range(1, 6):
        try:
            producer.send("work", timeout=0.1)
            print(f"{n}: sent")
        except dmxp.ChannelFull:
            print(f"{n}: still full")
```

On a new channel, both print `1: sent` to `4: sent`, then `5: still full`. Run one again and
all five are `still full`, because the messages are still there.

## Send and receive batches

`send_batch` sends all of the messages or none of them. They arrive one by one, in order. It
waits for room for all of them as `send` does. There is no batch receive, and Go has no batch
calls.

A batch with more messages than the channel has slots fails at once. If the sender is killed
during the call, the first part of the batch can still arrive.

Rust:

```rust
use dmxp::{Consumer, Producer};

fn main() -> std::io::Result<()> {
    let producer = Producer::open("batches")?;
    let consumer = Consumer::open("batches")?;

    let batch: [&[u8]; 3] = [b"a", b"b", b"c"];
    producer.send_batch(&batch)?;

    while let Some(message) = consumer.try_receive()? {
        println!("{}", String::from_utf8_lossy(&message));
    }
    Ok(())
}
```

Python:

```python
from dmxp import Consumer, Producer

with Producer("batches") as producer, Consumer("batches") as consumer:
    producer.send_batch([b"a", b"b", b"c"])

    while (message := consumer.try_receive()) is not None:
        print(message.text())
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
use dmxp::{Consumer, Producer};
use std::thread;

fn main() -> std::io::Result<()> {
    let producer = Producer::open("work")?;
    let consumer = Consumer::open("work")?;

    let workers: Vec<_> = (0..3)
        .map(|_| {
            let consumer = consumer.clone();
            thread::spawn(move || -> std::io::Result<usize> {
                let mut done = 0;
                while !consumer.receive()?.is_empty() {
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
        message = consumer.receive()
        if not message.data:
            return
        done.append(message.data)  # do the work here


with Producer("work") as producer, Consumer("work") as consumer:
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

Use one channel for each kind of message. There is no call that waits on several channels at
once. Use one thread for each channel, or look at them in turn, as here.

Rust:

```rust
use dmxp::{Consumer, Producer};
use std::time::Duration;

fn main() -> std::io::Result<()> {
    Producer::open("orders")?.send("order 1")?;
    Producer::open("logs")?.send("started")?;

    let channels = [Consumer::open("orders")?, Consumer::open("logs")?];
    let mut idle = 0;
    while idle < 10 {
        let mut got_any = false;
        for consumer in &channels {
            if let Some(message) = consumer.try_receive()? {
                let name = consumer.channel_name().unwrap_or_default();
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

from dmxp import Consumer, Producer

with Producer("orders") as orders, Producer("logs") as logs:
    orders.send("order 1")
    logs.send("started")

channels = {name: Consumer(name) for name in ("orders", "logs")}
idle = 0
while idle < 10:
    got_any = False
    for name, consumer in channels.items():
        if (message := consumer.try_receive()) is not None:
            print(f"{name}: {message.text()}")
            got_any = True
    if got_any:
        idle = 0
    else:
        idle += 1
        time.sleep(0.01)
```

On a new region, both print `orders: order 1` and `logs: started`.

## Send large messages

Send them like any other message. A message over 921 bytes goes to a separate shared-memory
store, by itself.

- One message can be at most 33,554,048 bytes (32 MB minus 384).
- Unread large messages can use 1 GB per region. Only Rust can change that, with
  `max_store_chunks`, when the region is created. When the store is full, a send fails at once
  with `out of shared memory`, until receivers catch up.
- Memory is freed in blocks of 32 MB, once every message in a block was read.
- In a container, give `/dev/shm` enough room. See [Containers](OPERATIONS.md#containers).

Rust:

```rust
use dmxp::{Consumer, DmxpError, Producer};

fn main() -> std::io::Result<()> {
    let producer = Producer::open("large")?;
    let consumer = Consumer::open("large")?;

    producer.send(vec![7u8; 5_000_000])?;
    println!("got {} bytes", consumer.receive()?.len());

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

with dmxp.Producer("large") as producer, dmxp.Consumer("large") as consumer:
    producer.send(bytes(5_000_000))
    print("got", len(consumer.receive()), "bytes")

    try:
        producer.send(bytes(40_000_000))
    except dmxp.MessageTooLarge as e:
        print(e)
```

Both print `got 5000000 bytes`, and then that the second message is too large.

## Request and reply

DMXP has no request and reply call: a channel goes one way. You can use one channel for
requests and another for replies. Put an ID in each request, and copy it into the reply, so that
the client can skip an old reply that was meant for an earlier run. This works with one client
at a time: a reply goes to whichever client takes it first. For several clients, give each its
own reply channel.

Rust, `server.rs`:

```rust
use dmxp::{Consumer, Producer};

fn main() -> std::io::Result<()> {
    let requests = Consumer::open("requests")?;
    let replies = Producer::open("replies")?;

    println!("serving");
    loop {
        let request = String::from_utf8_lossy(&requests.receive()?).into_owned();
        let (id, text) = request.split_once(' ').unwrap_or((request.as_str(), ""));
        replies.send(format!("{id} {}", text.to_uppercase()))?;
    }
}
```

Rust, `client.rs`:

```rust
use dmxp::{Consumer, Producer};
use std::time::Duration;

fn main() -> std::io::Result<()> {
    let requests = Producer::open("requests")?;
    let replies = Consumer::open("replies")?;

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
from dmxp import Consumer, Producer

with Producer("replies") as replies:
    print("serving", flush=True)
    for message in Consumer("requests"):
        request_id, _, text = message.text().partition(" ")
        replies.send(f"{request_id} {text.upper()}")
```

Python, `client.py`:

```python
import os

from dmxp import Consumer, Producer

with Producer("requests") as requests, Consumer("replies") as replies:
    request_id = str(os.getpid())
    requests.send(f"{request_id} hello")

    while (message := replies.receive(timeout=2)) is not None:
        reply_id, _, text = message.text().partition(" ")
        if reply_id == request_id:
            print("reply:", text)
            break
    else:
        print("no reply")
```

The client prints `reply: HELLO`. Stop the server with Ctrl-C.

## Stop cleanly

A program that stops between two receives loses nothing. A program that is killed while it
receives loses that message. To stop on a signal, wait in short steps and check whether you
should stop.

Rust, with the `ctrlc` crate (`cargo add ctrlc --features termination`, so that it also
handles `SIGTERM`):

```rust
use dmxp::Consumer;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

fn main() -> std::io::Result<()> {
    let consumer = Consumer::open("stoppable")?;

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

from dmxp import Consumer

stop = False


def request_stop(signum, frame):
    global stop
    stop = True


signal.signal(signal.SIGINT, request_stop)
signal.signal(signal.SIGTERM, request_stop)

with Consumer("stoppable") as consumer:
    print("waiting", flush=True)
    while not stop:
        if (message := consumer.receive(timeout=0.2)) is not None:
            print("got", len(message), "bytes")
print("stopped")
```

Go, where a context does the same:

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/neerajvipparla/DMXP-MPMC/go"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	jobs, err := dmxp.NewConsumer("stoppable")
	if err != nil {
		log.Fatal(err)
	}
	defer jobs.Close()

	fmt.Println("waiting")
	for {
		message, err := jobs.ReceiveContext(ctx)
		if errors.Is(err, context.Canceled) {
			break
		}
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("got", len(message.Data), "bytes")
	}
	fmt.Println("stopped")
}
```

Press Ctrl-C. Each prints `stopped`.

Without a handler, Ctrl-C raises `KeyboardInterrupt` in a waiting Python `receive`. That also
ends the program, but a message that arrives at that very moment can be lost.

## Notice that all senders are gone

By default a receiver waits for ever, so that a service keeps running while its senders
restart. If your receiver should end when the senders are done, ask for it. `receive` then fails
with "disconnected" once the channel is empty and no live program has had a producer for it for
the time you give. This covers senders that closed and senders that crashed.

- It counts also before the first sender: a receiver that starts long before it gives up.
- A sender that is paused, for example in a debugger, still counts.
- A program that holds a producer for the channel counts as a sender, also the receiver itself.
- A receive with a time limit never reports it.
- The consumer stays usable. Call again to wait for a new sender.

Rust:

```rust
use dmxp::{ChannelBuilder, DmxpError, Producer};
use std::time::Duration;

fn main() -> std::io::Result<()> {
    let producer = Producer::open("ending")?;
    let consumer = ChannelBuilder::new("ending")
        .disconnect_after(Duration::from_secs(1))
        .consumer()?;
    producer.send("last one")?;
    drop(producer);

    loop {
        match consumer.receive() {
            Ok(message) => println!("got {}", String::from_utf8_lossy(&message)),
            Err(e) if DmxpError::from_io(&e) == Some(&DmxpError::Disconnected) => {
                println!("no more senders");
                return Ok(());
            }
            Err(e) => return Err(e),
        }
    }
}
```

Python, where the loop over a consumer just ends:

```python
from dmxp import Consumer, Producer

with Producer("ending") as producer:
    producer.send("last one")

with Consumer("ending", disconnect_after=1.0) as consumer:
    for message in consumer:
        print("got", message.text())
print("no more senders")
```

Both print `got last one`, and after a second `no more senders`. With `receive()` in Python,
catch `dmxp.Disconnected`. In Go, open the consumer with
`dmxp.WithDisconnectAfter(time.Second)` and check `errors.Is(err, dmxp.ErrDisconnected)`.

## Choose the region

A region is one block of shared memory with its own channels. Programs share messages only if
they use the same region, so give your application, and each test run, a region of its own. A
region name is 1 to 40 bytes.

Without a code change, set the environment variable for every program:

```sh
export DMXP_REGION=myapp
```

Or name it in code, which wins over the variable:

| Language | Example |
|---|---|
| Rust | `ChannelBuilder::new("jobs").region("myapp").producer()?` |
| Python | `Producer("jobs", region="myapp")` |
| Go | `dmxp.NewProducer("jobs", dmxp.WithRegion("myapp"))` |
| C | the `region` field of `dmxp_options` |

A test can use a region of its own and delete it at the end:

```rust
use dmxp::{ChannelBuilder, Region};

fn main() -> std::io::Result<()> {
    let region = "docs-example";
    let producer = ChannelBuilder::new("jobs").region(region).producer()?;
    let consumer = ChannelBuilder::new("jobs").region(region).consumer()?;

    producer.send("test")?;
    assert_eq!(consumer.try_receive()?.as_deref(), Some(&b"test"[..]));

    // Close every handle, then delete the region.
    drop((producer, consumer));
    Region::reset(region, false)?;
    println!("passed");
    Ok(())
}
```

Python:

```python
import os

from dmxp import Consumer, Producer

region = f"docs-test-{os.getpid()}"

with Producer("jobs", region=region) as producer, Consumer("jobs", region=region) as consumer:
    producer.send("test")
    assert consumer.receive(timeout=1).data == b"test"
    print("passed in region", region)
```

The region stays after the script ends. To delete it:
`DMXP_REGION=docs-test-1234 dmxp reset`, with the name that the script printed.

## Choose the channel capacity

The capacity is the number of unread messages a channel can hold. It must be a power of two, at
least 2. A new channel has 1024 slots.

A capacity that you give means "at least". If the channel exists and is smaller, opening it
[grows](#grow-a-channel) it. If it is larger, it stays as it is. Without a capacity, an existing
channel never changes. To make a channel smaller, remove it or reset the region.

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

Rust: `ChannelBuilder::new("jobs").capacity(4096)`. Python: `Producer("jobs", capacity=4096)`.
Go: `dmxp.NewProducer("jobs", dmxp.WithCapacity(4096))`.

### Grow a channel

A channel can get more slots while programs send and receive. No message is lost or reordered,
and nobody has to open it again. Opening it with a larger capacity does it. To do it without
opening:

| Language | Call |
|---|---|
| Python | `dmxp.grow_channel("jobs", 4096)` |
| C | `dmxp_channel_grow(NULL, "jobs", 4096, &capacity)` |
| Rust | `Region::attach("myapp")?.grow_channel("jobs", 4096)?` |

The call gives the channel at least that many slots and returns the number it has afterwards.

- A bigger channel only buys time if nobody receives. It fills up too.
- The next growth has to wait until every message from before the last one was received, also
  by a receiver that is paused in the middle of it. Until then the call fails: `Busy` in Python,
  `ErrBusy` in Go, `DMXP_ERROR_BUSY` in C, and `GrowthPending` in Rust.
- The old slots' memory stays taken until the channel is removed or the region is reset.
- The region does not grow. It needs room for the new slots.
- Sends wait while the channel changes over, usually for less than a millisecond. If the program
  that grows it is paused at that moment, even `try_send` can take up to 10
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
received or processed it. Delivery is at most once.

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
from dmxp import Consumer, Producer

with Producer("confirmed") as confirmed:
    print("working", flush=True)
    for message in Consumer("tasks"):
        task_id, _, task = message.text().partition(" ")
        print("doing", task_id, task, flush=True)  # must be safe to repeat
        confirmed.send(task_id)  # only after the work is finished
```

`boss.py`:

```python
import os

from dmxp import Consumer, Producer

with Producer("tasks") as tasks, Consumer("confirmed") as confirmed:
    for number, task in enumerate(["resize", "upload"]):
        task_id = f"{os.getpid()}-{number}"
        while True:
            tasks.send(f"{task_id} {task}")
            reply = confirmed.receive(timeout=2)
            while reply is not None and reply.text() != task_id:
                reply = confirmed.receive(timeout=2)  # an old confirmation
            if reply is not None:
                print("confirmed", task)
                break
            print("no confirmation, sending again:", task)
```

Start the two in any order. The boss prints `confirmed resize` and `confirmed upload`. While the
worker is not running, the boss sends again every 2 seconds, and the copies wait in the channel.
A real program should limit the retries and handle a [full channel](#handle-a-full-channel).

Rust programs can count what a crash cost on each channel:

```rust
use dmxp::{Producer, Region};

fn main() -> std::io::Result<()> {
    let producer = Producer::open("counted")?;

    let name = std::env::var("DMXP_REGION").unwrap_or_else(|_| "default".to_string());
    let region = Region::attach(&name)?;
    if let Some(counters) = region.channel_counters(producer.channel_id()) {
        println!("lost messages: {}", counters.lost_messages);
    }
    Ok(())
}
```

On a new channel it prints `lost messages: 0`.

## A Python API with a worker

Your web application hands slow work to another process. Messages go one way: the API does not
get a result back.

`api.py`:

```python
from dmxp import Producer

jobs = Producer("images")


def upload(path):  # call this from your web framework's handler
    jobs.send_json({"path": path})


upload("cat.png")
```

`worker.py`:

```python
from dmxp import Consumer

for message in Consumer("images"):
    print("resizing", message.json()["path"], flush=True)
```

- Start them in any order. Start more workers to do more at once: each job goes to one of them.
- If the workers fall behind and the channel fills up, `send_json` waits up to 5 seconds and
  raises `dmxp.ChannelFull`. Catch it and answer "busy".
- A job that a worker was doing when it was killed is lost. See [Survive crashes](#survive-crashes).
- Web servers that fork their workers are fine: Python handles reopen in the child.

## Use asyncio in Python

In a web application that runs on asyncio, such as one made with FastAPI, a normal `send` or `receive`
that waits would hold up every other request. Use `send_async`, `receive_async` and `async for`.

Here each request sends a job to a worker, and one background task hands the results to the
requests that wait for them.

`api.py`:

```python
import asyncio
import itertools

from dmxp import Consumer, Producer

jobs = Producer("squares")
results = Consumer("squares-done")
numbers = itertools.count()
waiting = {}  # for each job, where its request waits


async def collect():  # start this once, when the application starts
    async for message in results:
        result = message.json()
        request = waiting.pop(result["job"], None)
        if request is not None and not request.done():
            request.set_result(result["square"])


async def square(n):  # a request handler
    job = next(numbers)
    waiting[job] = asyncio.get_running_loop().create_future()
    try:
        await jobs.send_json_async({"job": job, "n": n})
        return await asyncio.wait_for(waiting[job], timeout=10)
    finally:
        waiting.pop(job, None)


async def main():  # your web framework does this part
    collector = asyncio.create_task(collect())
    print(await asyncio.gather(*[square(n) for n in range(5)]))
    collector.cancel()


asyncio.run(main())
```

`worker.py`, a normal program:

```python
from dmxp import Consumer, Producer

with Consumer("squares") as jobs, Producer("squares-done") as results:
    for message in jobs:
        job = message.json()
        results.send_json({"job": job["job"], "square": job["n"] ** 2})
```

`api.py` prints `[0, 1, 4, 9, 16]`.

- Each process of the web server needs a channel of its own for the results, because a message goes
  to only one consumer. Put the process id into the channel's name and into the job.
- Cancelling a task that waits in `receive_async` or `send_async` loses nothing, so
  `asyncio.wait_for` and shutting down are safe. But a message that was returned is yours: receive
  and handle it in the same task, like `collect` does.
- If the workers fall behind, `send_json_async` waits up to 5 seconds and raises
  `dmxp.ChannelFull`, while other requests go on.

## A Go program with a Python model

A Go program sends texts, and a Python process runs the model on them. Messages go one way: the
Go program does not get an answer.

`model.py`:

```python
from dmxp import Consumer

for message in Consumer("texts"):
    text = message.json()["text"]
    print("classifying", text, flush=True)  # call your model here
```

`main.go`:

```go
package main

import (
	"log"

	"github.com/neerajvipparla/DMXP-MPMC/go"
)

func main() {
	texts, err := dmxp.NewProducer("texts")
	if err != nil {
		log.Fatal(err)
	}
	defer texts.Close()
	if err := texts.Send([]byte(`{"text":"good morning"}`)); err != nil {
		log.Fatal(err)
	}
}
```

Install the Python package and build the Go module as in
[Getting started](GETTING_STARTED.md). Run `python model.py` in one terminal and `go run .` in
another. Use `json.Marshal` to build the message from your own types. `Send` fails with
`dmxp.ErrChannelFull` if the model is more than 5 seconds behind and the channel is full.
