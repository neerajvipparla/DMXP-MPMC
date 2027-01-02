#!/usr/bin/env python3
"""Echo <count> messages from one channel to another (used by tests/ffi.rs)."""

import sys

import _path  # noqa: F401
from dmxp import Consumer, Producer


def main():
    source, sink, count = map(int, sys.argv[1:4])
    with Consumer(source) as consumer, Producer(sink) as producer:
        for _ in range(count):
            received = consumer.receive(timeout=10)
            if received is None:
                sys.exit("echo: timed out")
            if received.meta.channel_id != source or received.meta.payload_len != len(received):
                sys.exit(f"echo: bad metadata for {len(received)} bytes")
            producer.send(received.data)


if __name__ == "__main__":
    main()
