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
            for message in consumer:
                print(f"Received: {message.data.decode('utf-8', 'replace')}", flush=True)
        except KeyboardInterrupt:
            print("\nStopping...")


if __name__ == "__main__":
    main()
