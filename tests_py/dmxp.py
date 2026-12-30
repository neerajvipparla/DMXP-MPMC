"""Python bindings for DMXP, over the C interface declared in include/dmxp.h.

The library is found through the DMXP_LIB environment variable, or in this
repository's target/ directory (the newest of release and debug).
"""

from __future__ import annotations

import ctypes as c
import os
import sys
from pathlib import Path

SUCCESS = 0
ERROR_NULL_POINTER = -1
ERROR_INVALID_ARG = -2
ERROR_CHANNEL_FULL = -4
ERROR_EMPTY = -5
ERROR_INTERNAL = -6
ERROR_TIMEOUT = -7
ERROR_MESSAGE_TOO_LARGE = -8
ERROR_CORRUPT = -9
ERROR_DISCONNECTED = -10
ERROR_INCOMPATIBLE_VERSION = -11
ERROR_OUT_OF_MEMORY = -12

MAX_CHANNELS = 256


class Meta(c.Structure):
    """FFIMessageMeta in dmxp.h."""

    _fields_ = [
        ("message_id", c.c_uint64),
        ("timestamp_ns", c.c_uint64),
        ("channel_id", c.c_uint32),
        ("message_type", c.c_uint32),
        ("sender_pid", c.c_uint32),
        ("sender_runtime", c.c_uint16),
        ("flags", c.c_uint16),
        ("payload_len", c.c_uint32),
    ]


class DMXPError(Exception):
    """A failed call; `code` is one of the ERROR_* values, or None."""

    def __init__(self, message, code=None):
        super().__init__(message if code is None else f"{message} (error {code})")
        self.code = code


_library = None


def _find_library():
    explicit = os.environ.get("DMXP_LIB")
    if explicit:
        return explicit
    name = "libdmxp_mpmc.dylib" if sys.platform == "darwin" else "libdmxp_mpmc.so"
    target = Path(__file__).resolve().parent.parent / "target"
    built = [p for p in (target / "release" / name, target / "debug" / name) if p.exists()]
    if not built:
        raise DMXPError(f"{name} not found: run `cargo build --release` or set DMXP_LIB")
    return str(max(built, key=lambda p: p.stat().st_mtime))


def library():
    """Load the library once and declare its functions."""
    global _library
    if _library is not None:
        return _library
    lib = c.CDLL(_find_library())
    handle, size, psize = c.c_void_p, c.c_size_t, c.POINTER(c.c_size_t)
    pmeta = c.POINTER(Meta)
    for name, restype, argtypes in [
        ("dmxp_last_error", size, [c.c_char_p, size]),
        ("dmxp_channel_count", c.c_int32, []),
        ("dmxp_list_channels", c.c_int32, [c.POINTER(c.c_uint32), size, psize]),
        ("dmxp_producer_new", handle, [c.c_uint32, c.c_uint32]),
        ("dmxp_producer_send", c.c_int32, [handle, c.c_char_p, size]),
        ("dmxp_producer_send_batch", c.c_int32, [handle, c.POINTER(c.c_char_p), psize, size]),
        ("dmxp_producer_free", None, [handle]),
        ("dmxp_consumer_new", handle, [c.c_uint32]),
        ("dmxp_consumer_receive_ext", c.c_int32, [handle, c.c_int32, c.c_char_p, psize, pmeta]),
        ("dmxp_consumer_peek_timeout", c.c_int32, [handle, c.c_int32, c.c_char_p, psize, pmeta]),
        ("dmxp_consumer_free", None, [handle]),
    ]:
        function = getattr(lib, name)
        function.restype = restype
        function.argtypes = argtypes
    _library = lib
    return lib


def last_error():
    """The text of this thread's last failure."""
    lib = library()
    need = lib.dmxp_last_error(None, 0)
    buf = c.create_string_buffer(need + 1)
    lib.dmxp_last_error(buf, len(buf))
    return buf.value.decode("utf-8", "replace")


def _check(code):
    if code != SUCCESS:
        raise DMXPError(last_error(), code)


def channel_count():
    count = library().dmxp_channel_count()
    if count < 0:
        raise DMXPError(last_error(), count)
    return count


def list_channels():
    ids = (c.c_uint32 * MAX_CHANNELS)()
    count = c.c_size_t()
    _check(library().dmxp_list_channels(ids, MAX_CHANNELS, c.byref(count)))
    return list(ids[: count.value])


class _Handle:
    _free = None  # name of the C function
    _handle = None

    def close(self):
        if self._handle:
            getattr(self._lib, self._free)(self._handle)
            self._handle = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def __del__(self):
        self.close()


class Producer(_Handle):
    """Sends to a channel, creating it if needed."""

    _free = "dmxp_producer_free"

    def __init__(self, channel_id, capacity=1024):
        self._lib = library()
        self._handle = self._lib.dmxp_producer_new(channel_id, capacity)
        if not self._handle:
            raise DMXPError(last_error())

    def send(self, data):
        """Send one message (str or bytes). DMXPError.code tells why it failed."""
        data = _as_bytes(data)
        _check(self._lib.dmxp_producer_send(self._handle, data, len(data)))

    def send_batch(self, messages):
        """Send all of the messages or none of them."""
        messages = [_as_bytes(m) for m in messages]
        count = len(messages)
        pointers = (c.c_char_p * count)(*messages)
        lengths = (c.c_size_t * count)(*map(len, messages))
        _check(self._lib.dmxp_producer_send_batch(self._handle, pointers, lengths, count))


class Consumer(_Handle):
    """Receives from an existing channel."""

    _free = "dmxp_consumer_free"

    def __init__(self, channel_id):
        self._lib = library()
        self._size = 4096  # grows to fit the largest message seen
        self._handle = self._lib.dmxp_consumer_new(channel_id)
        if not self._handle:
            raise DMXPError(last_error())

    def receive(self, timeout_ms=None):
        """Return (payload, Meta), or None if there is no message.

        timeout_ms: 0 doesn't wait. None waits for as long as there is a producer: 5 seconds
        after the last one is gone it raises ERROR_DISCONNECTED. A blocking call can't be
        interrupted with Ctrl-C; loop with a timeout if that matters.
        """
        return self._read(self._lib.dmxp_consumer_receive_ext, timeout_ms)

    def peek(self, timeout_ms=0):
        """Like receive, but leave the message in the queue."""
        return self._read(self._lib.dmxp_consumer_peek_timeout, timeout_ms)

    def _read(self, function, timeout_ms):
        timeout = -1 if timeout_ms is None else int(timeout_ms)
        size = self._size
        while True:
            buf = c.create_string_buffer(size)
            length = c.c_size_t(size)
            meta = Meta()
            code = function(self._handle, timeout, buf, c.byref(length), c.byref(meta))
            if code == SUCCESS:
                return c.string_at(buf, length.value), meta
            if code in (ERROR_EMPTY, ERROR_TIMEOUT):
                return None
            if code == ERROR_INVALID_ARG and length.value > size:
                # The message is kept for us; ask again with room for it.
                size = self._size = length.value
                continue
            raise DMXPError(last_error(), code)


def _as_bytes(data):
    return data.encode("utf-8") if isinstance(data, str) else bytes(data)
