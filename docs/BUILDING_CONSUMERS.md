# Using DMXP from C and other languages

Every language goes through the library: Rust directly, others through the C interface in
[include/dmxp.h](../include/dmxp.h). Do not write a client that reads the shared memory
itself; crash recovery would not know about it.

Build the library first with `cargo build --release`.

## C

```c
#include <stdio.h>
#include "dmxp.h"

int main(void) {
    ProducerHandle *producer = dmxp_producer_new(7, 1024); /* channel, slots */
    ConsumerHandle *consumer = producer ? dmxp_consumer_new(7) : NULL;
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
cc main.c -Iinclude -Ltarget/release -ldmxp_mpmc -Wl,-rpath,"$PWD/target/release" -o main
./main
```

Run these from the repository root.

Rules that matter:

- If the buffer is too small, receive returns `DMXP_ERROR_INVALID_ARG` and puts the size in
  `*out_len`. The handle keeps the message; call again with a larger buffer.
- A negative timeout waits while there is a producer, and returns `DMXP_ERROR_DISCONNECTED`
  after 5 seconds without one.
- `DMXP_ERROR_CORRUPT` means one message was lost. Keep receiving.
- `dmxp_last_error` and `dmxp_last_error_code` are per thread.
- Threads may share a handle, but no call may overlap its free.
- After `fork()`, open new handles in the child.

The result codes are explained in [OPERATIONS.md](OPERATIONS.md#errors).

## Go

[examples/go_demo/main.go](../examples/go_demo/main.go) calls the C interface with cgo.

## Python

```python
from dmxp import Consumer, Producer

with Producer(7) as producer, Consumer(7) as consumer:
    producer.send(b"hello")
    payload, meta = consumer.receive()
    print(payload.decode())
```

See [python/README.md](../python/README.md) for the rest.

## Rust

Use `ChannelBuilder`. Besides `with_channel_id` it has:

| Method | Effect | Default |
|---|---|---|
| `with_region` | which region to use | `DMXP_REGION`, else `default` |
| `with_capacity` | slots, for a new channel | 1024 |
| `with_buffer_size` | region size, for a new region | 128 MB |
| `with_max_store_chunks` | 32 MB chunks for large messages, for a new region | 32 |
| `with_disconnect_after` | when a blocking receive gives up without producers; `None` never | 5 s |

A consumer can `receive`, `receive_timeout`, `receive_blocking` and `peek`; a producer can
`send` and `send_batch`. Run `cargo doc --open` for the details.
