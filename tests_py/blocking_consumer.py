#!/usr/bin/env python3
"""Print messages from a channel until Ctrl-C.

Usage: python blocking_consumer.py <channel_id>
"""

import sys

import _path  # noqa: F401
from dmxp import Consumer


def main():
    if len(sys.argv) < 2:
        sys.exit("Usage: python blocking_consumer.py <channel_id>")
    channel_id = int(sys.argv[1])

    with Consumer(channel_id) as consumer:
        print("Waiting for messages...", flush=True)
        try:
            while True:
                # a timed wait, so that Ctrl-C is noticed
                received = consumer.receive(timeout=0.2)
                if received is not None:
                    print(f"Received: {received[0].decode('utf-8', 'replace')}", flush=True)
        except KeyboardInterrupt:
            print("\nStopping...")


if __name__ == "__main__":
    main()
