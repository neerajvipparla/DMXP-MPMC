#!/usr/bin/env python3
"""Check that the wrapper's Meta struct matches FFIMessageMeta in include/dmxp.h."""

import ctypes as c

import _path  # noqa: F401
from dmxp import Meta


def main():
    offsets = {
        "message_id": 0,
        "timestamp_ns": 8,
        "channel_id": 16,
        "message_type": 20,
        "sender_pid": 24,
        "sender_runtime": 28,
        "flags": 30,
        "payload_len": 32,
    }
    assert c.sizeof(Meta) == 40, c.sizeof(Meta)
    assert [name for name, _ in Meta._fields_] == list(offsets)
    for name, offset in offsets.items():
        assert getattr(Meta, name).offset == offset, name
    print("ctypes validation passed")


if __name__ == "__main__":
    main()
