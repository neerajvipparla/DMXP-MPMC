# DMXP for Go

Send messages between processes on one machine through shared memory. Programs in Go, Python,
Rust and C can use the same channel. Linux and macOS, x86_64 and arm64.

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
	if err := jobs.Send([]byte("hello")); err != nil {
		log.Fatal(err)
	}

	inbox, err := dmxp.NewConsumer("jobs") // usually in another program
	if err != nil {
		log.Fatal(err)
	}
	defer inbox.Close()
	message, err := inbox.Receive()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(message.Data))
}
```

## Install

Not released yet, so `go get` alone doesn't work. You need Go 1.24, a C compiler and Rust.
Clone this repository and `stable-fragmented-buffer` side by side, then build the library in
this repository's root:

```sh
cargo rustc --release --lib --crate-type staticlib
```

In your own module, point to the checkout:

```sh
go mod edit -replace github.com/neerajvipparla/DMXP-MPMC/go=/path/to/DMXP-MPMC/go
go get github.com/neerajvipparla/DMXP-MPMC/go
```

The library becomes part of your program, which needs no other DMXP file. After building the
library again, build your program with `go build -a`: Go doesn't notice the change by itself.

## Use

| Call | Behaviour |
|---|---|
| `Send` | If the channel is full, waits for room for up to 5 seconds, then `ErrChannelFull` |
| `SendContext` | The same, until the context ends |
| `TrySend` | Never waits |
| `Receive` | Waits for ever |
| `ReceiveContext` | Waits until the context ends. A message that was taken is always returned. |
| `TryReceive` | Never waits; the second result says whether there was a message |
| `Close` | Ends the calls in progress with `ErrClosed` |

| Option | Meaning |
|---|---|
| `WithCapacity(4096)` | Room for at least this many messages, a power of two. New channels have 1,024. |
| `WithDisconnectAfter(5*time.Second)` | `Receive` fails with `ErrDisconnected` when the channel is empty and has had no live producer for this long. Not if the context has a deadline. |
| `WithRegion("myapp")` | A group of programs with channels of their own. The default is the environment variable `DMXP_REGION`. |

- A channel is a name of 1 to 64 bytes, or a number from `"0"` to `"255"`. A channel that has a
  name can't be opened by its number.
- Sender and receiver can start in any order.
- Compare errors with `errors.Is(err, dmxp.ErrChannelFull)`. `ErrCorrupt` means that one message
  was lost; keep receiving.
- Goroutines may share a producer or a consumer. That is better than one each, because every
  consumer that waits uses an OS thread, and a region has room for 1,024 threads.
- Delivery is at most once. Programs that share a region must trust each other.

The environment variable `DMXP_REGION_SIZE` (such as `64M`) sets the size of a new region. See
[OPERATIONS.md](../docs/OPERATIONS.md) for the rest.

## Test

```sh
go vet ./... && go test -race ./...
go test -run '^$' -bench .
```

The tests use the region `dmxp-go-tests-4`, unless `DMXP_REGION` is set.

## How releases will work

The package uses cgo and a static library for each platform. Compiled libraries don't go into
this repository. CI puts them into a separate one: a Go module with a folder for each of macOS
and Linux, x86_64 and arm64, and Alpine (musl). Each folder holds `libdmxp.a` and a Go file with
its linker flags. `internal/capi/link.go` is then replaced by one file for each platform that
imports its folder (`scripts/use-go-libraries.sh`), and `go get` fetches everything: about 3.5 MB
for all six.

To make a library small, CI (`scripts/package-go.sh`) links it into one object file that exports
only the functions of `dmxp.h`, and removes debug information and LLVM bitcode. This also avoids
clashes with other Rust libraries in the same program. The Alpine library includes Rust's
`libunwind.a`.

- A Go module in a folder is released with a tag such as `go/v0.1.0`.
- Alpine users build with `-tags musl`, because Go can't tell the two kinds of Linux apart.
- Programs need `CGO_ENABLED=1` and a C compiler, also when building for another platform.
- `internal/capi/dmxp.h` is a copy of `include/dmxp.h`; a test compares them.
