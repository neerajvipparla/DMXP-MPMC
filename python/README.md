# dmxp

Python bindings for DMXP, a lock-free message queue in shared memory. Processes on one
machine send messages to each other through channels with names, with no server.

Python 3.9 or later, Linux and macOS. No runtime dependencies.

## Install

`dmxp` is not on PyPI yet, so build it from source. That needs [Rust](https://rustup.rs) and
pip 21.3 or later (`python3 -m pip install --upgrade pip`):

```sh
git clone https://github.com/neerajvipparla/DMXP-MPMC
git clone https://github.com/neerajvipparla/stable-fragmented-buffer
cd DMXP-MPMC
pip wheel ./python --no-deps -w dist
pip install dist/dmxp-*.whl
```

The wheel contains the compiled library, so installing it on another machine needs no Rust. It
works with every Python 3 version from 3.9 on the platform it was built for.

## Use

`producer.py`:

```python
from dmxp import Producer

with Producer("jobs") as producer:
    producer.send("hello")                    # str is sent as UTF-8
    producer.send_json({"id": 7})
    producer.send_batch([b"two", b"three"])   # all or none
```

`consumer.py`:

```python
from dmxp import Consumer

with Consumer("jobs") as consumer:
    for message in consumer:                  # until Ctrl-C
        print(message.meta.message_id, message.text())
```

Start them in any order. Messages stay in the channel after the producer exits.

## API

| Call | What it does |
|---|---|
| `Producer(channel, *, region=None, capacity=None)` | Opens a channel for sending, creating it if needed. `channel` is a name, or a number from 0 to 255. |
| `Consumer(channel, *, region=None, capacity=None, disconnect_after=None)` | Opens it for receiving. |
| `producer.send(data, timeout=5.0)` | Sends `str` or bytes. If the channel is full, waits for room, then raises `ChannelFull`. `None` waits for ever. |
| `producer.try_send(data)` | The same, without waiting. |
| `producer.send_json(value, timeout=5.0)` | Sends a value as JSON. |
| `producer.send_batch(messages, timeout=5.0)` | Sends all or none. |
| `consumer.receive(timeout=None)` | A `Message`, or `None` if none came within `timeout` seconds. `None` waits for ever. |
| `consumer.try_receive()` | The same, without waiting. |
| `consumer.peek(timeout=0)` | Like `receive`, but leaves the message in the channel. |
| `for message in consumer` | Receives until the consumer is closed. |
| `await consumer.receive_async(timeout=None)`, `async for message in consumer` | For [asyncio](#asyncio), like the normal calls. |
| `await producer.send_async(data, timeout=5.0)`, `send_json_async`, `send_batch_async` | The same. |
| `close()`, `closed`, `with` | Closes the handle. Calls that are waiting end within about 0.1 seconds. |
| `grow_channel(channel, capacity, *, region=None)` | Makes room for at least `capacity` messages while the channel is in use, and returns the capacity it has now. |
| `remove_channel(channel, *, region=None)` | Removes a channel, its name and its messages. Raises `Busy` if it is open. |

- **`Message`** has `data` (bytes), `meta`, `text()` and `json()`. `bytes(message)` and
  `len(message)` work. A message is always true, also an empty one.
- **`capacity`** is a number of messages, a power of two. A smaller channel grows. Without it, a new
  channel has room for 1,024, and an existing one stays as it is.
- **`disconnect_after`**, in seconds: a `receive()` without a timeout raises `Disconnected`, and the
  loop ends, once the channel is empty and no live process has had a producer for it for so long.
- **`region`** gives a group of programs channels of their own. The default is the environment
  variable `DMXP_REGION`. `DMXP_REGION_SIZE` (for example `64M`) is the size of a new region.
  `DMXP_LIB` loads another build of the library.
- **Errors** are `DMXPError`, with the library's message and its code in `.code`. The common ones are
  subclasses: `ChannelFull`, `Disconnected`, `NotFound`, `MessageTooLarge`, `OutOfMemory`,
  `IncompatibleVersion`, `Busy` and `Corrupt`. `Corrupt` means that one message was lost; keep
  receiving. A wrong argument can also be a `ValueError` or a `TypeError`.
- **Threads** may share a producer or a consumer.
- **After `fork()`** the child can use the handles of its parent: they open the channel again by
  themselves.
- **Ctrl-C** ends a waiting send or receive within about 0.1 seconds. A message that arrives at the
  same time stays in the channel.

## asyncio

```python
import asyncio

from dmxp import Consumer, Producer


async def work(jobs):
    async for message in jobs:                # other tasks run while this one waits
        print(message.text())


async def main():
    with Producer("jobs") as producer, Consumer("jobs") as consumer:
        worker = asyncio.create_task(work(consumer))
        await producer.send_async("hello")
        await asyncio.sleep(0.1)
        worker.cancel()


asyncio.run(main())
```

The calls mean the same as the normal ones, with the same errors, and never block the event loop.
You can mix both on one producer or consumer, and share it between tasks, event loops and threads.

- **Cancelling loses nothing.** A `receive_async` that is cancelled, also by `asyncio.wait_for` or a
  `TaskGroup`, has taken no message. A `send_async` that is cancelled has sent nothing.
- **A message that was returned is yours.** If you start `receive_async()` as a task of its own, and
  nobody reads the result of that task, the message is lost. So receive and handle a message in the
  same task, as above.
- **Waiting is cheap.** For all tasks that wait on one consumer, one thread of the package waits. It
  doesn't keep the program from ending. To wait for messages takes about 0.2% of a processor core for
  each consumer, and to wait for room in a full channel about 5% for each producer.
- After `close()`, that thread can keep the channel open for up to 0.1 seconds.

## The `dmxp` command

```sh
dmxp status             # channels, waiting messages, who sends and receives
dmxp doctor             # what is wrong, and what to do
dmxp send jobs "hello"  # try a channel without writing code
dmxp peek jobs          # show the next message without taking it
dmxp reset              # delete the region with all its messages
```

More in [Operating DMXP](https://github.com/neerajvipparla/DMXP-MPMC/blob/main/docs/OPERATIONS.md#the-dmxp-command).

## Limits

- **One machine only.** There is no networking.
- **A message can be lost if its receiver crashes** after taking it: there is no acknowledgement.
- **All programs that share a region must be trusted.** Any of them can read, change or damage it.
- **Linux and macOS only.**

## Tests

```sh
python -m unittest discover -s python/tests
```
