# Getting started

Two programs on one machine pass messages: one sends, one receives. In Rust, Python or Go.

## What you need

- Linux or macOS.
- [Rust](https://rustup.rs) 1.83 or later, for every language for now.
- For Python: Python 3.9 or later.
- For Go: Go 1.24 and a C compiler.

## Get the source

DMXP is not on crates.io, PyPI or a Go module server yet, so you install it from source. Clone
both repositories side by side.

```sh
git clone https://github.com/neerajvipparla/DMXP-MPMC
git clone https://github.com/neerajvipparla/stable-fragmented-buffer
```

## Rust

Make a project next to them:

```sh
cargo new hello-dmxp
cd hello-dmxp
cargo add dmxp --path ../DMXP-MPMC
mkdir src/bin
```

`src/bin/sender.rs`:

```rust
use dmxp::Producer;

fn main() -> std::io::Result<()> {
    // Creates the region and the channel if they don't exist.
    let producer = Producer::open("jobs")?;
    for n in 1..=3 {
        producer.send(format!("hello {n}"))?;
    }
    println!("sent 3 messages");
    Ok(())
}
```

`src/bin/receiver.rs`:

```rust
use dmxp::Consumer;

fn main() -> std::io::Result<()> {
    // Creates them too, so the receiver may start first.
    let consumer = Consumer::open("jobs")?;
    loop {
        // Waits for a message, for ever.
        let message = consumer.receive()?;
        println!("got: {}", String::from_utf8_lossy(&message));
    }
}
```

Run the sender, then the receiver:

```sh
cargo run --release --bin sender
cargo run --release --bin receiver
```

The sender prints `sent 3 messages` and exits. The receiver prints the three messages and waits
for more:

```
got: hello 1
got: hello 2
got: hello 3
```

Stop it with Ctrl-C. The messages waited in shared memory after the sender had exited.

You can also start the receiver first, in one terminal, and the sender after it, in another.

## Python

Install the package in a virtual environment, from the folder that holds both repositories.
pip must be 21.3 or later.

```sh
python3 -m venv venv
. venv/bin/activate
pip install --upgrade pip
pip install ./DMXP-MPMC/python
```

`sender.py`:

```python
from dmxp import Producer

with Producer("jobs") as producer:
    for n in range(1, 4):
        producer.send(f"hello {n}")
print("sent 3 messages")
```

`receiver.py`:

```python
from dmxp import Consumer

with Consumer("jobs") as consumer:
    for message in consumer:  # waits for ever
        print("got:", message.text())
```

```sh
python sender.py
python receiver.py
```

The output is the same as in Rust. Programs in different languages use the same channels, so
you can also run the Rust sender and the Python receiver.

## Go

The package uses cgo and a static library that you build first. In `DMXP-MPMC`:

```sh
cargo rustc --release --lib --crate-type staticlib
```

Make a module next to the repositories:

```sh
mkdir hello-dmxp-go
cd hello-dmxp-go
go mod init hello
go mod edit -replace github.com/neerajvipparla/DMXP-MPMC/go=../DMXP-MPMC/go
mkdir sender receiver
```

`sender/main.go`:

```go
package main

import (
	"fmt"
	"log"

	"github.com/neerajvipparla/DMXP-MPMC/go"
)

func main() {
	jobs, err := dmxp.NewProducer("jobs")
	if err != nil {
		log.Fatal(err)
	}
	defer jobs.Close()
	for n := 1; n <= 3; n++ {
		if err := jobs.Send(fmt.Appendf(nil, "hello %d", n)); err != nil {
			log.Fatal(err)
		}
	}
	fmt.Println("sent 3 messages")
}
```

`receiver/main.go`:

```go
package main

import (
	"fmt"
	"log"

	"github.com/neerajvipparla/DMXP-MPMC/go"
)

func main() {
	jobs, err := dmxp.NewConsumer("jobs")
	if err != nil {
		log.Fatal(err)
	}
	defer jobs.Close()
	for {
		message, err := jobs.Receive() // waits for ever
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("got:", string(message.Data))
	}
}
```

```sh
go get github.com/neerajvipparla/DMXP-MPMC/go
go run ./sender
go run ./receiver
```

The library becomes part of your program. After building the library again, build your program
with `go build -a`, because Go does not notice the change by itself.

## Starting and stopping programs

A channel and its messages are in shared memory. They do not belong to a program.

| You do this | What happens |
|---|---|
| Start the receiver before any sender has ever run | It creates the channel and waits. |
| Stop the sender | Messages it had sent stay in the channel. A waiting receiver keeps waiting. |
| Stop the receiver while it waits | Nothing is lost. Messages stay until a receiver takes them. |
| Start the receiver again | It gets the oldest message that nobody has taken. |
| Kill a receiver while it receives | That one message is lost. |
| Run the sender twice before the receiver | The receiver gets 6 messages. |
| Reboot | Everything is gone. |

Because a receiver creates the channel if it is missing, a typo in a name is not an error. The
receiver waits on the new, empty channel. To see which channels exist and who uses them, run
`dmxp status`; `dmxp doctor` points out receivers that have no sender. The `dmxp` command comes
with the Python package.

## Reset

A reset deletes the region: all channels and all messages. Stop your programs first.

```sh
dmxp reset
```

It refuses while a program is still using the region. Without the Python package, run it from
the source: `cargo run --release --example reset_region`, in `DMXP-MPMC`. The next program that
opens the region creates an empty one. More in [Resetting a region](OPERATIONS.md#resetting-a-region).

All these programs use the region `default`. To keep your programs apart from others on the
machine, set `DMXP_REGION` to a name of your own for every program, and for the reset, or
[name the region in code](GUIDE.md#choose-the-region):

```sh
export DMXP_REGION=myapp
```

## Next

- [Guide](GUIDE.md): channel names, timeouts, full channels, several workers, large messages and more.
- [API reference](API.md)
- [Troubleshooting](TROUBLESHOOTING.md)
- [Limits](../README.md#limits). Read them before you use DMXP for real work.
