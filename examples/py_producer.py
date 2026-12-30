#!/usr/bin/env python3
"""Send a few messages to the Go consumer in go_demo/ (channel 100)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "python" / "src"))

from dmxp import Producer  # noqa: E402


def main():
    with Producer(100) as producer:
        for message in ["Hello from Python!", "Data Packet 1", "Data Packet 2", "Bye from Python!"]:
            print(f"Python sending: {message}")
            producer.send(message)


if __name__ == "__main__":
    main()
