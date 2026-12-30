# Getting started

Two programs on one machine pass messages: one sends, one receives. First in Rust, then in Python.

## What you need

- Linux or macOS.
- [Rust](https://rustup.rs) 1.83 or later. Python also needs it, to build the library.
- For Python: Python 3.9 or later.

The packages are not published yet, so you build from source. Make an empty folder and clone
both repositories into it, side by side:

```sh
git clone https://github.com/neerajvipparla/DMXP-MPMC
git clone https://github.com/neerajvipparla/stable-fragmented-buffer
```

Run the commands below from that folder.

## Rust

Make a project next to the two repositories:

```sh
cargo new hello-dmxp
cd hello-dmxp
cargo add dmxp-mpmc --path ../DMXP-MPMC
mkdir src/bin
```

`src/bin/sender.rs`:

```rust
use dmxp_mpmc::MPMC::ChannelBuilder;

fn main() -> std::io::Result<()> {
    // Creates the region and channel 7 if they don't exist.
    let producer = ChannelBuilder::new().with_channel_id(7).build_producer()?;
    for n in 1..=3 {
        producer.send(format!("hello {n}"))?;
    }
    println!("sent 3 messages");
    Ok(())
}
```

`src/bin/receiver.rs`:

```rust
use dmxp_mpmc::MPMC::ChannelBuilder;
use dmxp_mpmc::DmxpError;

fn main() -> std::io::Result<()> {
    // Fails if no sender has created the channel yet.
    let consumer = ChannelBuilder::new().with_channel_id(7).build_consumer()?;
    loop {
        match consumer.receive_blocking() {
            Ok(message) => println!("got: {}", String::from_utf8_lossy(&message)),
            // Nothing left, and no sender for 5 seconds.
            Err(e) if DmxpError::from_io(&e) == Some(&DmxpError::Disconnected) => {
                println!("the sender is gone");
                return Ok(());
            }
            Err(e) => return Err(e),
        }
    }
}
```

Run the sender, then the receiver:

```sh
cargo run --release --bin sender
cargo run --release --bin receiver
```

The sender prints `sent 3 messages` and exits. The receiver prints the three messages, waits
5 seconds, and prints `the sender is gone`:

```
got: hello 1
got: hello 2
got: hello 3
the sender is gone
```

The messages waited in shared memory after the sender had exited.

## Python

Install the package in a virtual environment. Start in the folder with the two repositories.
The install compiles the library, which needs Rust.

```sh
python3 -m venv venv
. venv/bin/activate
pip install --upgrade pip    # 21.3 or later is needed
pip install ./DMXP-MPMC/python
```

`sender.py`:

```python
from dmxp import Producer

# Creates the region and channel 7 if they don't exist.
with Producer(7) as producer:
    for n in range(1, 4):
        producer.send(f"hello {n}")
print("sent 3 messages")
```

`receiver.py`:

```python
import dmxp

# Fails if no sender has created the channel yet.
with dmxp.Consumer(7) as consumer:
    while True:
        try:
            payload, meta = consumer.receive()
        except dmxp.DMXPError as e:
            # Nothing left, and no sender for 5 seconds.
            if e.code != dmxp.ERROR_DISCONNECTED:
                raise
            print("the sender is gone")
            break
        print("got:", payload.decode())
```

```sh
python sender.py
python receiver.py
```

The output is the same as in Rust. Rust and Python programs use the same channels, so you can
also run the Rust sender and the Python receiver.

## Starting and stopping programs

A channel and its messages are in shared memory. They do not belong to a program.

| You do this | What happens |
|---|---|
| Stop the sender | Messages it had sent stay in the channel. A waiting receiver gives up 5 seconds after the last sender is gone. |
| Stop the receiver while it waits | Nothing is lost. Messages stay until a receiver takes them. |
| Start the receiver again | It gets the oldest message that nobody has taken. |
| Kill a receiver while it receives | That one message is lost. |
| Run the sender twice before the receiver | The receiver gets 6 messages. |
| Start the receiver before any sender has ever run | It fails, because the channel does not exist. |
| Reboot | Everything is gone. |

To let programs start in any order, see [Start in any order](GUIDE.md#start-in-any-order).

## Reset

A reset deletes the region: all channels and all messages. Stop your programs first. Then run
this from `DMXP-MPMC`:

```sh
cargo run --release --example reset_region
```

It prints `reset ok`, or `refused: region is in use by a live process`. The next sender creates
an empty region. More in [Resetting a region](OPERATIONS.md#resetting-a-region).

All these programs use the region `default`. To keep your programs apart from others on the
machine, set `DMXP_REGION` to a name of your own for every program, and for the reset:

```sh
export DMXP_REGION=myapp
```

## Next

- [Guide](GUIDE.md): timeouts, full channels, several workers, large messages and more.
- [API reference](API.md)
- [Troubleshooting](TROUBLESHOOTING.md)
- [Limits](../README.md#limits). Read them before you use DMXP for real work.
