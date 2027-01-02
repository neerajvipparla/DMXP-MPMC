# Using DMXP from C and other languages

Every language goes through the library: Rust directly, others through the C interface in
[include/dmxp.h](../include/dmxp.h). Do not write a client that reads the shared memory
itself; crash recovery would not know about it.

Build the library first with `cargo build --release`.

## C

`main.c`:

```c
#include <stdio.h>
#include "dmxp.h"

int main(void) {
    ProducerHandle *producer = dmxp_producer_open("jobs", NULL);
    ConsumerHandle *consumer = producer ? dmxp_consumer_open("jobs", NULL) : NULL;
    if (!consumer) {
        char error[256];
        dmxp_last_error(error, sizeof error);
        fprintf(stderr, "%s\n", error);
        return 1;
    }

    dmxp_producer_send(producer, (const uint8_t *)"hello", 5);

    uint8_t buffer[1024];
    size_t length = sizeof buffer;
    int32_t code = dmxp_consumer_receive_ext(consumer, 1000, buffer, &length, NULL);
    if (code == DMXP_SUCCESS)
        printf("%.*s\n", (int)length, buffer);

    dmxp_consumer_free(consumer);
    dmxp_producer_free(producer);
    return code == DMXP_SUCCESS ? 0 : 1;
}
```

```sh
cc main.c -Iinclude -Ltarget/release -ldmxp -Wl,-rpath,"$PWD/target/release" -o main
./main
```

Run these from the repository root. It prints `hello`.

Rules that matter:

- A channel is a string: a name, or a number written as text. `NULL` options mean the defaults.
  Set `size` to `sizeof(dmxp_options)` when you pass options.
- Opening creates the region and the channel if they are missing, so programs can start in any
  order.
- `dmxp_producer_send` waits up to 5 seconds for room. `dmxp_producer_send_timeout` with 0 never
  waits, and with a negative value waits for ever.
- If the buffer is too small, receive returns `DMXP_ERROR_INVALID_ARG` and puts the size in
  `*out_len`. The handle keeps the message; call again with a larger buffer.
- A negative timeout on receive waits for ever. With `disconnect_after_ms` set, it returns
  `DMXP_ERROR_DISCONNECTED` once there has been no producer for that long.
- `DMXP_ERROR_CORRUPT` means one message was lost. Keep receiving.
- `dmxp_last_error` and `dmxp_last_error_code` are per thread.
- Threads may share a handle, but no call may overlap its free.
- After `fork()`, open new handles in the child.

The calls are listed in the [API reference](API.md#c), and the result codes are explained in
[OPERATIONS.md](OPERATIONS.md#errors).

## Go

There is a Go package, so you don't have to write cgo code. See
[Getting started](GETTING_STARTED.md#go) and [go/README.md](../go/README.md).

## Python

```python
from dmxp import Consumer, Producer

with Producer("jobs") as producer, Consumer("jobs") as consumer:
    producer.send("hello")
    print(consumer.receive().text())
```

See [python/README.md](../python/README.md) for the rest.

## Rust

Use `Producer::open("jobs")` and `Consumer::open("jobs")`. For settings, use `ChannelBuilder`:

```rust
use dmxp::ChannelBuilder;
use std::time::Duration;

fn main() -> std::io::Result<()> {
    let producer = ChannelBuilder::new("jobs").region("myapp").capacity(4096).producer()?;
    let consumer = ChannelBuilder::new("jobs")
        .region("myapp")
        .disconnect_after(Duration::from_secs(5))
        .consumer()?;
    producer.send("hello")?;
    println!("{} bytes", consumer.receive()?.len());
    Ok(())
}
```

| Method | Effect | Default |
|---|---|---|
| `region` | which region to use | `DMXP_REGION`, else `default` |
| `capacity` | at least this many slots | 1024 for a new channel |
| `region_size` | region size, for a new region | 128 MB |
| `max_store_chunks` | 32 MB chunks for large messages, for a new region | 32 |
| `disconnect_after` | when `receive` gives up without producers | never |

A consumer can `receive`, `receive_timeout`, `try_receive` and `peek`; a producer can `send`,
`send_timeout`, `try_send` and `send_batch`. Run `cargo doc --open` for the details.
