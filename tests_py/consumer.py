#!/usr/bin/env python3
"""Drain channels 0..<num_channels>, without waiting for more.

Usage: python consumer.py <num_channels> [messages_per_channel]
"""

import sys
import time

import _path  # noqa: F401
from dmxp import Consumer, DMXPError


def drain(channel_id, limit):
    try:
        consumer = Consumer(channel_id)
    except DMXPError as e:
        print(f"  Channel {channel_id}: {e}")
        return 0
    with consumer:
        count = 0
        while count < limit:
            received = consumer.receive(timeout=0)
            if received is None:
                break
            if count < 5:
                print(f"  [{count}] {received[0][:80].decode('utf-8', 'replace')}")
            count += 1
    return count


def main():
    if len(sys.argv) < 2:
        sys.exit("Usage: python consumer.py <num_channels> [messages_per_channel]")
    num_channels = int(sys.argv[1])
    expected = int(sys.argv[2]) if len(sys.argv) > 2 else 1000

    start = time.time()
    total = 0
    for channel_id in range(num_channels):
        count = drain(channel_id, expected)
        print(f"Channel {channel_id}: received {count}")
        total += count

    elapsed = max(time.time() - start, 1e-9)
    print(f"Total received: {total} of {num_channels * expected} "
          f"in {elapsed:.3f}s ({total / elapsed:.0f} messages/sec)")


if __name__ == "__main__":
    main()
