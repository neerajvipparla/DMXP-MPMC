#!/usr/bin/env python3
"""Send and receive one small and one large message through the C library.

Run `cargo build --release` first.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "python" / "src"))

from dmxp import Consumer, Producer, channel_count, list_channels  # noqa: E402


def main():
    channel_id = 99
    with Producer(channel_id, 2048) as producer, Consumer(channel_id) as consumer:
        print(f"Channels: {list_channels()} ({channel_count()} in total)")
        producer.send("Hello with metadata!")
        producer.send(b"x" * 100_000)
        for _ in range(2):
            received = consumer.receive(timeout=1)
            if received is None:
                sys.exit("timed out")
            data, meta = received
            print(f"Received {len(data)} bytes: {data[:40]!r} "
                  f"(id={meta.message_id}, pid={meta.sender_pid})")


if __name__ == "__main__":
    main()
