# dmxp

Python bindings for DMXP, a lock-free message queue in shared memory. Processes on one
machine send messages to each other through numbered channels (0 to 255), with no server.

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

A producer creates the channel, so start it first. `producer.py`:

```python
from dmxp import Producer

with Producer(1) as producer:
    producer.send("hello")                    # str is sent as UTF-8
    producer.send_batch([b"two", b"three"])   # all or none
```

`consumer.py`:

```python
from dmxp import Consumer

with Consumer(1) as consumer:
    while (received := consumer.receive(timeout=1.0)) is not None:
        payload, meta = received
        print(meta.message_id, payload.decode())
```

Messages stay in the queue after the producer exits, so these can run one after the other.

## API

| Call | What it does |
|---|---|
| `Producer(channel_id, capacity=1024)` | Opens or creates a channel. `capacity` is in messages, a power of two. |
| `producer.send(data)` | Sends `str` or bytes. Doesn't wait when the channel is full. |
| `producer.send_batch(messages)` | Sends all or none. |
| `Consumer(channel_id)` | Opens an existing channel. |
| `consumer.receive(timeout=None)` | `(bytes, Meta)`, or `None` if nothing came within `timeout` seconds. |
| `consumer.peek(timeout=0)` | The same, leaving the message in the queue. |
| `close()`, `with` | Releases the handle. |
| `channel_count()`, `list_channels()` | What the region holds. |
| `grow_channel(channel, capacity)` | Gives a channel at least `capacity` slots while it is in use, and returns the number it has. |

Failures raise `DMXPError`, with the library's message and its code in `.code` (for example
`dmxp.ERROR_CHANNEL_FULL`). `receive()` with no timeout raises `ERROR_DISCONNECTED` 5 seconds
after the last producer is gone. Threads may share a producer or a consumer.

`grow_channel` loses and reorders nothing, but a bigger channel only buys time if nobody
receives. It raises `ERROR_BUSY` until every message from before the last growth is received.
The old slots' memory stays taken until the region is reset.

Set `DMXP_REGION` to give a group of programs a queue of their own, and `DMXP_REGION_SIZE` (for
example `64M`) to choose the size of a new one. `DMXP_LIB` loads another build of the library.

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
- **All programs that share a queue must be trusted.** Any of them can read, change or damage it.
- **Linux and macOS only.**
- **After `fork()`, the child must open its own handles.** Inherited ones raise `DMXPError`.
- **Ctrl-C ends a waiting `receive()`**, but if a message arrives at that very moment, it can be lost.

## Tests

```sh
python -m unittest discover -s python/tests
```
