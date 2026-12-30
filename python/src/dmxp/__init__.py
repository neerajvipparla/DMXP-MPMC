"""DMXP: a shared-memory message queue for processes on one machine.

    with Producer(1) as producer, Consumer(1) as consumer:
        producer.send(b"hello")
        payload, meta = consumer.receive(timeout=1.0)

The environment variable DMXP_REGION picks the shared-memory region, and DMXP_REGION_SIZE
(such as "64M") the size of a new one. All programs that share a region must trust each other.
"""

from __future__ import annotations

import ctypes as c
import math
import os
import threading
import time
from typing import Iterable, List, Optional, Tuple, Union

from ._ffi import (
    ERROR_BUSY,
    ERROR_CHANNEL_FULL,
    ERROR_CORRUPT,
    ERROR_DISCONNECTED,
    ERROR_EMPTY,
    ERROR_INCOMPATIBLE_VERSION,
    ERROR_INTERNAL,
    ERROR_INVALID_ARG,
    ERROR_MESSAGE_TOO_LARGE,
    ERROR_NOT_FOUND,
    ERROR_NULL_POINTER,
    ERROR_OUT_OF_MEMORY,
    ERROR_TIMEOUT,
    SUCCESS,
    DMXPError,
    Meta,
    last_error,
    library,
)

__version__ = "0.1.0"
MAX_CHANNELS = 256  # channel IDs are 0 to 255

__all__ = [
    "Producer", "Consumer", "Meta", "DMXPError", "channel_count", "list_channels",
    "grow_channel",
    "last_error", "library", "MAX_CHANNELS", "SUCCESS", "ERROR_NULL_POINTER",
    "ERROR_INVALID_ARG", "ERROR_CHANNEL_FULL", "ERROR_EMPTY", "ERROR_INTERNAL",
    "ERROR_TIMEOUT", "ERROR_MESSAGE_TOO_LARGE", "ERROR_CORRUPT", "ERROR_DISCONNECTED",
    "ERROR_INCOMPATIBLE_VERSION", "ERROR_OUT_OF_MEMORY", "ERROR_NOT_FOUND", "ERROR_BUSY",
]

Data = Union[str, bytes, bytearray, memoryview]

# Waits are split into slices this long, so that Ctrl-C and close() are noticed.
_SLICE_MS = 100
# How long a wait without a timeout goes on when there is no producer; it may be restarting.
_DISCONNECT_AFTER = 5.0
_BUFFER_SIZE = 4096

# Bumped in a forked child, which must not use (or lock) the handles it inherited.
_fork_generation = 0


def _after_fork_in_child() -> None:
    global _fork_generation
    _fork_generation += 1


os.register_at_fork(after_in_child=_after_fork_in_child)


def channel_count() -> int:
    """The number of channels in the region, which must exist."""
    count = library().dmxp_channel_count()
    if count < 0:
        raise DMXPError(last_error(), count)
    return count


def list_channels() -> List[int]:
    """The IDs of the channels in the region."""
    ids = (c.c_uint32 * MAX_CHANNELS)()
    count = c.c_size_t()
    _check(library().dmxp_list_channels(ids, MAX_CHANNELS, c.byref(count)))
    return list(ids[: count.value])


def grow_channel(channel: int, capacity: int) -> int:
    """Make sure that a channel has at least capacity slots (a power of two), while
    programs use it, and return the capacity that it has now. The channel must exist.

    Raises DMXPError with code ERROR_BUSY if messages from before the last growth are
    still unread or being received.
    """
    now = c.c_uint32()
    channel, capacity = _u32("channel", channel), _u32("capacity", capacity)
    _check(library().dmxp_channel_grow(channel, capacity, c.byref(now)))
    return now.value


def _check(code: int) -> None:
    if code != SUCCESS:
        raise DMXPError(last_error(), code)


def _u32(name: str, value: int) -> int:
    # ctypes would silently truncate a number that doesn't fit.
    if not 0 <= value <= 0xFFFF_FFFF:
        raise ValueError(f"{name} must be between 0 and 2**32 - 1, not {value}")
    return value


def _as_bytes(data: Data) -> bytes:
    if isinstance(data, str):
        return data.encode("utf-8")
    # Unlike bytes(), this refuses an int instead of sending that many zeros.
    return data if type(data) is bytes else memoryview(data).tobytes()


class _Handle:
    """Owns one C handle. It is freed once, and never while a call is using it."""

    _kind = ""  # "producer" or "consumer"
    _ptr: Optional[int] = None

    def _open(self, *args: int) -> None:
        self._lib = library()
        self._lock = threading.RLock()
        self._active = 0  # calls now using the handle
        self._closed = False
        self._generation = _fork_generation
        self._ptr = getattr(self._lib, f"dmxp_{self._kind}_new")(*args)
        if not self._ptr:
            raise DMXPError(last_error(), self._lib.dmxp_last_error_code())

    def _acquire(self) -> int:
        if self._generation != _fork_generation:
            raise DMXPError(
                f"this {self._kind} was created before fork(); open a new one in the child",
                ERROR_INTERNAL,
            )
        with self._lock:
            if self._closed:
                raise DMXPError(f"the {self._kind} is closed")
            self._active += 1
            return self._ptr  # type: ignore[return-value]

    def _release(self) -> None:
        with self._lock:
            self._active -= 1
            self._free_if_unused()

    def _free_if_unused(self) -> None:
        if self._closed and not self._active and self._ptr:
            ptr, self._ptr = self._ptr, None
            getattr(self._lib, f"dmxp_{self._kind}_free")(ptr)

    @property
    def closed(self) -> bool:
        return self._ptr is None or self._closed

    def close(self) -> None:
        """Close the handle; safe to call again, and from any thread.

        A call that another thread is making keeps the handle until it returns.
        """
        if not self._ptr:
            return
        if self._generation != _fork_generation:
            self._ptr = None  # the parent's; leave it alone
            return
        with self._lock:
            self._closed = True
            self._free_if_unused()

    def __enter__(self):
        self._acquire()  # refuses a closed handle
        self._release()
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __del__(self) -> None:
        self.close()


class Producer(_Handle):
    """Sends to a channel, creating the region and the channel if needed.

    capacity is in messages, a power of two. Threads may share a producer.
    """

    _kind = "producer"

    def __init__(self, channel_id: int, capacity: int = 1024) -> None:
        self._open(_u32("channel_id", channel_id), _u32("capacity", capacity))

    def send(self, data: Data) -> None:
        """Send one message (str is sent as UTF-8). Doesn't wait: a full channel
        raises DMXPError with code ERROR_CHANNEL_FULL."""
        data = _as_bytes(data)
        handle = self._acquire()
        try:
            _check(self._lib.dmxp_producer_send(handle, data, len(data)))
        finally:
            self._release()

    def send_batch(self, messages: Iterable[Data]) -> None:
        """Send all of the messages or none of them."""
        items = [_as_bytes(m) for m in messages]
        count = len(items)
        pointers = (c.c_char_p * count)(*items)
        lengths = (c.c_size_t * count)(*map(len, items))
        handle = self._acquire()
        try:
            _check(self._lib.dmxp_producer_send_batch(handle, pointers, lengths, count))
        finally:
            self._release()


class Consumer(_Handle):
    """Receives from an existing channel. Threads may share a consumer."""

    _kind = "consumer"

    def __init__(self, channel_id: int) -> None:
        self._local = threading.local()  # each thread's receive buffer
        self._open(_u32("channel_id", channel_id))

    def receive(self, timeout: Optional[float] = None) -> Optional[Tuple[bytes, Meta]]:
        """Take the next message as (payload, Meta), or None if none came in time.

        timeout is in seconds; 0 doesn't wait. None waits for as long as there is a
        producer, and raises DMXPError(ERROR_DISCONNECTED) 5 seconds after the last one
        is gone. Ctrl-C and close() end any wait within about 0.1 seconds.
        """
        return self._read("dmxp_consumer_receive_ext", timeout)

    def peek(self, timeout: Optional[float] = 0) -> Optional[Tuple[bytes, Meta]]:
        """Like receive, but leave the message in the queue. Doesn't wait by default."""
        return self._read("dmxp_consumer_peek_timeout", timeout)

    def _read(self, function: str, timeout: Optional[float]) -> Optional[Tuple[bytes, Meta]]:
        if timeout is not None and not timeout >= 0:  # also refuses NaN
            raise ValueError(f"timeout must be None or at least 0 seconds, not {timeout}")
        deadline = math.inf if timeout is None else time.monotonic() + timeout
        alone_since: Optional[float] = None
        call = getattr(self._lib, function)
        # Taken out while in use, so that a signal handler can't write into it.
        buf = self._local.__dict__.pop("buf", None) or c.create_string_buffer(_BUFFER_SIZE)
        length = c.c_size_t()
        meta = Meta()
        handle = self._acquire()
        try:
            while True:
                left = max(0.0, deadline - time.monotonic())
                millis = math.ceil(min(left * 1000, _SLICE_MS))
                length.value = len(buf)
                code = call(handle, millis, buf, c.byref(length), c.byref(meta))
                if code == SUCCESS:
                    return c.string_at(buf, length.value), meta
                if code == ERROR_INVALID_ARG and length.value > len(buf):
                    # The library keeps the message for us; ask again with room for it.
                    buf = c.create_string_buffer(length.value)
                    continue
                if code not in (ERROR_EMPTY, ERROR_TIMEOUT):
                    raise DMXPError(last_error(), code)
                if time.monotonic() >= deadline:
                    return None
                if self._closed:
                    raise DMXPError("the consumer is closed")
                if deadline == math.inf:
                    alone = self._lib.dmxp_consumer_disconnected(handle)
                    if alone < 0:
                        raise DMXPError(last_error(), alone)
                    now = time.monotonic()
                    alone_since = (now if alone_since is None else alone_since) if alone else None
                    if alone_since is not None and now - alone_since >= _DISCONNECT_AFTER:
                        raise DMXPError(
                            "channel is empty and has no live producer", ERROR_DISCONNECTED
                        )
        finally:
            self._local.buf = buf
            self._release()
