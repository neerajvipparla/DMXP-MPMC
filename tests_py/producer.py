#!/usr/bin/env python3
"""Send messages to channels 0..<num_channels>.

Usage: python producer.py <num_channels> <messages_per_channel>
"""

import sys
import time

import _path  # noqa: F401
from dmxp import DMXPError, ERROR_CHANNEL_FULL, Producer


def main():
    if len(sys.argv) < 3:
        sys.exit("Usage: python producer.py <num_channels> <messages_per_channel>")
    num_channels, per_channel = int(sys.argv[1]), int(sys.argv[2])

    start = time.time()
    total = 0
    for channel_id in range(num_channels):
        sent = 0
        with Producer(channel_id) as producer:
            for i in range(per_channel):
                try:
                    producer.send(f"Python message {i} from channel {channel_id}")
                except DMXPError as e:
                    if e.code != ERROR_CHANNEL_FULL:
                        raise
                    print(f"  Channel {channel_id} full after {sent} messages")
                    break
                sent += 1
        print(f"Channel {channel_id}: sent {sent}")
        total += sent

    elapsed = max(time.time() - start, 1e-9)
    print(f"Total sent: {total} of {num_channels * per_channel} "
          f"in {elapsed:.3f}s ({total / elapsed:.0f} messages/sec)")


if __name__ == "__main__":
    main()
