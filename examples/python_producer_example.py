#!/usr/bin/env python3
"""Single and batched sends from Python. Run `cargo build --release` first."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "python" / "src"))

from dmxp import Producer  # noqa: E402

for channel_id in range(4):
    with Producer(channel_id) as producer:
        producer.send(f"Hello to channel {channel_id}")
        producer.send_batch([f"Message {i}" for i in range(10)])
    print(f"Sent 11 messages to channel {channel_id}")
