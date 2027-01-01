#!/usr/bin/env python3
"""Send and receive one small and one large message through the C library.

Run `cargo build --release` first.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "python" / "src"))

from dmxp import Consumer, Producer  # noqa: E402


def main():
    with Producer("demo", capacity=2048) as producer, Consumer("demo") as consumer:
        producer.send("Hello with metadata!")
        producer.send(b"x" * 100_000)
        for _ in range(2):
            message = consumer.receive(timeout=1)
            if message is None:
                sys.exit("timed out")
            print(f"Received {len(message)} bytes: {message.data[:40]!r} "
                  f"(id={message.meta.message_id}, pid={message.meta.sender_pid})")


if __name__ == "__main__":
    main()
