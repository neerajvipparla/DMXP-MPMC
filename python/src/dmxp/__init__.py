"""DMXP: a shared-memory message queue for processes on one machine.

>>> from dmxp import Consumer, Producer
>>> with Producer("hello") as producer, Consumer("hello") as consumer:
...     producer.send("hi")
...     print(consumer.receive().text())
hi

The producer and the consumer are usually in different programs, which can start in any order.

The environment variable DMXP_REGION picks the shared-memory region, and DMXP_REGION_SIZE
(such as "64M") the size of a new one. All programs that share a region must trust each other.
"""

from __future__ import annotations

import ctypes as c
import json
import math
import os
import threading
import time
import types
from collections import deque
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncIterator,
    Callable,
    Deque,
    Dict,
    Generator,
    Iterable,
    Iterator,
    Optional,
    Tuple,
    TypeVar,
    Union,
)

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
    Busy,
    ChannelFull,
    Corrupt,
    Disconnected,
    DMXPError,
    IncompatibleVersion,
    MessageTooLarge,
    Meta,
    NotFound,
    Options,
    OutOfMemory,
    disconnected,
    error,
    library,
)

if TYPE_CHECKING:
    from ._async import Line

__version__ = "0.1.0"

__all__ = [
    "Producer", "Consumer", "Message", "Meta", "grow_channel", "remove_channel",
    "DMXPError", "ChannelFull", "Disconnected", "NotFound", "MessageTooLarge", "OutOfMemory",
    "IncompatibleVersion", "Busy", "Corrupt",
    "SUCCESS", "ERROR_NULL_POINTER", "ERROR_INVALID_ARG", "ERROR_CHANNEL_FULL", "ERROR_EMPTY",
    "ERROR_INTERNAL", "ERROR_TIMEOUT", "ERROR_MESSAGE_TOO_LARGE", "ERROR_CORRUPT",
    "ERROR_DISCONNECTED", "ERROR_INCOMPATIBLE_VERSION", "ERROR_OUT_OF_MEMORY",
    "ERROR_NOT_FOUND", "ERROR_BUSY",
]

Data = Union[str, bytes, bytearray, memoryview]

# The library can't be interrupted, so waits are split into slices this long, in which Ctrl-C
# and close() are noticed.
_SLICE_MS = 100
_BUFFER_SIZE = 4096

# An asyncio task that never has to wait would keep the others of its event loop from running. So
# after so many seconds it lets them, before its next message.
_TURN = 0.001


class _Turn(threading.local):
    """When the turn of a task ends, for each thread, and so for each event loop."""

    end = 0.0


_turn = _Turn()

# Changes in a forked child, which must not use (or lock) what it inherited from its parent.
_fork_generation = 0
# Held by the thread of a child that opens a handle again. Reentrant, because the garbage
# collector can close another handle at any moment.
_fork_lock = threading.RLock()


def _after_fork_in_child() -> None:
    global _fork_generation, _fork_lock
    _fork_generation += 1
    _fork_lock = threading.RLock()


os.register_at_fork(after_in_child=_after_fork_in_child)


def grow_channel(channel: Union[str, int], capacity: int, *, region: Optional[str] = None) -> int:
    """Make sure that a channel has room for at least capacity messages (a power of two),
    while programs use it, and return the capacity that it has now.

    The channel must exist, or this raises NotFound. Raises Busy if messages from before the
    last growth are still unread or being received.
    """
    now = c.c_uint32()
    _check(library().dmxp_channel_grow(
        _region_name(region), _channel_name(channel), _check_capacity(capacity), c.byref(now)))
    return now.value


def remove_channel(channel: Union[str, int], *, region: Optional[str] = None) -> None:
    """Remove a channel, its name and the messages in it.

    Raises Busy if a live process has the channel open, and NotFound if it doesn't exist.
    """
    _check(library().dmxp_channel_remove(_region_name(region), _channel_name(channel)))


def _check(code: int) -> None:
    if code != SUCCESS:
        raise error(code)


def _c_string(what: str, text: str) -> bytes:
    if not isinstance(text, str):
        raise TypeError(f"a {what} is a str, not {type(text).__name__}")
    if "\0" in text:  # C would take it for the end
        raise ValueError(f"a {what} can't contain a zero byte")
    return text.encode("utf-8")


def _channel_name(channel: Union[str, int]) -> bytes:
    if not isinstance(channel, int):
        return _c_string("channel", channel)
    if not 0 <= channel <= 255:  # "-7" would be a name
        raise ValueError(f"a channel number is 0 to 255, not {channel}")
    return b"%d" % channel


def _region_name(region: Optional[str]) -> bytes:
    """Never leaves the choice to the library, because a forked child must get the same region."""
    if region is None:
        return os.fsencode(os.environ.get("DMXP_REGION") or "default")
    return _c_string("region name", region)


def _check_capacity(capacity: int) -> int:
    # 0 would mean the default, and ctypes silently truncates a number that doesn't fit.
    if not 0 < capacity < 2**32:
        raise ValueError(f"the capacity must be between 1 and 2**32 - 1, not {capacity}")
    return capacity


def _first_slice(timeout: Optional[float]) -> int:
    """How many milliseconds to wait at first. Refuses a bad timeout."""
    if timeout is None or timeout * 1000 >= _SLICE_MS:
        return _SLICE_MS
    if timeout >= 0:
        return math.ceil(timeout * 1000)
    raise ValueError(f"a time must be None or at least 0 seconds, not {timeout}")  # also NaN


def _next_slice(deadline: float) -> int:
    """The same for the rest of the time. 0 if it is over."""
    return math.ceil(min(max(0.0, deadline - time.monotonic()) * 1000, _SLICE_MS))


@types.coroutine
def _next_turn() -> Generator[None, None, None]:
    """Let the other tasks run, like asyncio.sleep(0)."""
    yield
    _turn.end = time.monotonic() + _TURN


def _as_bytes(data: Data) -> bytes:
    if type(data) is bytes:
        return data
    if isinstance(data, str):
        return data.encode("utf-8")
    # Unlike bytes(), this refuses an int instead of sending that many zeros.
    return memoryview(data).tobytes()


def _batch(messages: Iterable[Data]) -> Tuple[Any, Any, int]:
    """The pointers, the lengths and the number of them."""
    if isinstance(messages, str):
        raise TypeError("a batch is several messages, not a str")
    items = [_as_bytes(m) for m in messages]
    count = len(items)
    return (c.c_char_p * count)(*items), (c.c_size_t * count)(*map(len, items)), count


class Message:
    """A received message. `data` has its bytes, and `meta` what is known about it.

    bytes(message) and len(message) work on the data. A message is always true, also an empty
    one, so `if message:` tells it from None.
    """

    __slots__ = ("data", "meta")

    data: bytes
    meta: Meta

    def __init__(self, data: bytes, meta: Meta) -> None:
        self.data = data
        self.meta = meta

    def text(self) -> str:
        """The data as UTF-8 text."""
        return self.data.decode("utf-8")

    def json(self) -> Any:
        """The value in the data, which must be JSON, as from Producer.send_json."""
        return json.loads(self.data)

    def __bytes__(self) -> bytes:
        return self.data

    def __len__(self) -> int:
        return len(self.data)

    def __bool__(self) -> bool:
        return True

    def __repr__(self) -> str:
        more = "..." if len(self.data) > 40 else ""
        return f"<dmxp.Message {self.data[:40]!r}{more}, {len(self.data)} bytes>"


_H = TypeVar("_H", bound="_Handle")


class _Handle:
    """Owns one C handle. It is freed once, and never while a call is using it."""

    _kind = ""  # "producer" or "consumer"
    _closed = True  # until it is open
    _ptr: Optional[int] = None

    def __init__(
        self, channel: Union[str, int], region: Optional[str], capacity: Optional[int]
    ) -> None:
        self._channel = _channel_name(channel)
        self._region = _region_name(region)
        self._capacity = 0 if capacity is None else _check_capacity(capacity)
        self._lib = library()
        self._open()
        self._closed = False

    def _open(self) -> None:
        options = Options(c.sizeof(Options), self._region, self._capacity)
        ptr = getattr(self._lib, f"dmxp_{self._kind}_open")(self._channel, c.byref(options))
        if not ptr:
            raise error(self._lib.dmxp_last_error_code())
        self._ptr = ptr
        self._lock = threading.RLock()
        self._active = 0  # calls now using the handle
        self._lines: Dict[Any, Line[Any]] = {}  # asyncio tasks that wait, see _async.py
        # Last, because other threads of a forked child may be looking.
        self._generation = _fork_generation

    def _acquire(self) -> int:
        if self._generation != _fork_generation:
            self._reopen()
        with self._lock:
            if self._closed:
                raise self._closed_error()
            self._active += 1
            return self._ptr  # type: ignore[return-value]

    def _reopen(self) -> None:
        """We are in a forked child. The handle belongs to the parent: forget it, without
        freeing anything, and open another one."""
        with _fork_lock:
            if self._generation != _fork_generation:
                if self._closed:
                    raise self._closed_error()
                self._open()

    def _release(self) -> None:
        with self._lock:
            self._active -= 1
            if self._closed:
                self._free_if_unused()

    def _free_if_unused(self) -> None:
        if self._closed and not self._active and self._ptr:
            ptr, self._ptr = self._ptr, None
            getattr(self._lib, f"dmxp_{self._kind}_free")(ptr)

    def _closed_error(self) -> DMXPError:
        return DMXPError(f"the {self._kind} is closed")

    @property
    def closed(self) -> bool:
        """Whether close() was called."""
        return self._closed

    def close(self) -> None:
        """Close it. Safe to call again, and from any thread. Calls that are waiting end with a
        DMXPError within about 0.1 seconds, and later ones at once."""
        if self._closed:
            return
        with _fork_lock:
            if self._generation != _fork_generation:
                self._closed = True  # The open handle is the parent's. Leave it alone.
                return
        with self._lock:
            self._closed = True
            self._free_if_unused()

    def __enter__(self: _H) -> _H:
        self._acquire()  # refuses a closed handle
        self._release()
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __del__(self) -> None:
        self.close()

    def __repr__(self) -> str:
        state = ", closed" if self._closed else ""
        return f"<dmxp.{type(self).__name__} {self._channel.decode()!r}{state}>"


class Producer(_Handle):
    """Sends messages to a channel. Opening it creates the region and the channel if needed.

    channel is a name, or a number from 0 to 255. region is the default one unless given; see
    the module. capacity is a number of messages, a power of two: a smaller channel grows.
    Without it, a new channel has room for 1,024, and an existing one stays as it is.

    >>> with Producer("orders") as orders:
    ...     orders.send("a text, or bytes")
    ...     orders.send_json({"id": 7})
    ...     orders.send_batch(["one", "two"])
    >>> with Consumer("orders") as consumer:
    ...     [len(consumer.receive()) for _ in range(4)]
    [16, 8, 3, 3]

    If the channel is full, a send waits for room. Threads may share a producer. In a forked
    child it opens the channel again by itself.
    """

    _kind = "producer"

    def __init__(
        self,
        channel: Union[str, int],
        *,
        region: Optional[str] = None,
        capacity: Optional[int] = None,
    ) -> None:
        super().__init__(channel, region, capacity)

    def send(self, data: Data, timeout: Optional[float] = 5.0) -> None:
        """Send one message. A str is sent as UTF-8.

        If the channel is full, wait for room for timeout seconds, or for ever if it is None,
        and then raise ChannelFull. Then, as with every other error, nothing was sent.
        """
        if type(data) is not bytes:
            data = _as_bytes(data)
        self._send(self._lib.dmxp_producer_send_timeout, timeout, data, len(data))

    def try_send(self, data: Data) -> None:
        """Send one message without waiting. Raises ChannelFull if there is no room."""
        self.send(data, 0)

    def send_json(self, value: Any, timeout: Optional[float] = 5.0) -> None:
        """Send a value as JSON. Otherwise like send."""
        self.send(json.dumps(value, allow_nan=False, separators=(",", ":")), timeout)

    def send_batch(self, messages: Iterable[Data], timeout: Optional[float] = 5.0) -> None:
        """Send all of the messages or none of them, with nothing from others in between.

        Waits for room for all of them, like send. More messages than the channel has room for
        raise DMXPError at once.
        """
        self._send(self._lib.dmxp_producer_send_batch_timeout, timeout, *_batch(messages))

    def _send(self, call: Callable[..., int], timeout: Optional[float], *what: Any) -> None:
        millis = _first_slice(timeout)
        handle = self._acquire()
        try:
            code = call(handle, *what, millis)
            if code == SUCCESS:
                return
            deadline = math.inf if timeout is None else time.monotonic() + timeout - millis / 1000
            while code == ERROR_CHANNEL_FULL:
                millis = _next_slice(deadline)
                if not millis:
                    break
                if self._closed:
                    raise self._closed_error()
                code = call(handle, *what, millis)
            _check(code)
        finally:
            self._release()

    async def send_async(self, data: Data, timeout: Optional[float] = 5.0) -> None:
        """Like send, for asyncio: other tasks run while it waits for room.

        If it is cancelled, the message was not sent.

        >>> import asyncio
        >>> async def main():
        ...     with Producer("greetings") as producer, Consumer("greetings") as consumer:
        ...         await producer.send_async("hello")
        ...         print((await consumer.receive_async()).text())
        >>> asyncio.run(main())
        hello
        """
        if type(data) is not bytes:
            data = _as_bytes(data)
        await self._send_async(
            1, self._lib.dmxp_producer_send_timeout, timeout, data, len(data))

    async def send_json_async(self, value: Any, timeout: Optional[float] = 5.0) -> None:
        """Send a value as JSON. Otherwise like send_async.

        >>> import asyncio
        >>> async def main():
        ...     with Producer("greetings") as producer, Consumer("greetings") as consumer:
        ...         await producer.send_json_async({"id": 7})
        ...         print((await consumer.receive_async()).json())
        >>> asyncio.run(main())
        {'id': 7}
        """
        await self.send_async(
            json.dumps(value, allow_nan=False, separators=(",", ":")), timeout)

    async def send_batch_async(
        self, messages: Iterable[Data], timeout: Optional[float] = 5.0
    ) -> None:
        """Like send_batch, for asyncio. If it is cancelled, none of the messages was sent.

        >>> import asyncio
        >>> async def main():
        ...     with Producer("greetings") as producer, Consumer("greetings") as consumer:
        ...         await producer.send_batch_async(["one", "two"])
        ...         print([(await consumer.receive_async()).text() for _ in range(2)])
        >>> asyncio.run(main())
        ['one', 'two']
        """
        batch = _batch(messages)
        await self._send_async(
            batch[-1], self._lib.dmxp_producer_send_batch_timeout, timeout, *batch)

    async def _send_async(
        self, count: int, call: Callable[..., int], timeout: Optional[float], *what: Any
    ) -> None:
        def attempt() -> Optional[bool]:
            handle = self._acquire()
            try:
                code = call(handle, *what, 0)
            finally:
                self._release()
            if code == ERROR_CHANNEL_FULL:
                return None
            _check(code)
            return True

        millis = _first_slice(timeout)
        if time.monotonic() >= _turn.end:
            await _next_turn()
        sent = attempt()
        if not sent and millis:
            from . import _async

            sent = await _async.room_line(self, count).wait(attempt, timeout)
            _turn.end = time.monotonic() + _TURN
        if not sent:
            raise error(ERROR_CHANNEL_FULL)


class _Target:
    """Where the library puts a message."""

    __slots__ = ("buf", "length", "meta")

    def __init__(self) -> None:
        self.buf = c.create_string_buffer(_BUFFER_SIZE)
        self.length = c.c_size_t()
        self.meta = Meta()

    def read(self, call: Callable[..., int], handle: int, millis: int) -> Optional[Message]:
        length, meta = self.length, self.meta
        while True:
            buf = self.buf
            length.value = len(buf)
            code = call(handle, millis, buf, c.byref(length), c.byref(meta))
            if code == SUCCESS:
                return Message(c.string_at(buf, length.value), meta)
            if code == ERROR_INVALID_ARG and length.value > len(buf):
                # The library keeps the message for us; ask again with room for it.
                self.make_room()
            elif code in (ERROR_EMPTY, ERROR_TIMEOUT):
                return None
            else:
                raise error(code)

    def make_room(self) -> None:
        """For a message of `length` bytes."""
        if self.length.value > len(self.buf):
            self.buf = c.create_string_buffer(self.length.value)

    def message(self) -> Message:
        return Message(c.string_at(self.buf, self.length.value), self.meta)


class Consumer(_Handle):
    """Receives messages from a channel. Each message goes to one consumer. Opening it creates
    the region and the channel if needed, so the consumer may start before the producer.

    channel, region and capacity are as for a Producer.

    >>> with Consumer("jobs", disconnect_after=0) as jobs:
    ...     with Producer("jobs") as producer:
    ...         producer.send_batch(["one", "two"])
    ...     for message in jobs:
    ...         print(message.text())
    one
    two

    With disconnect_after, in seconds, a receive without a timeout raises Disconnected, and the
    loop ends, once the channel is empty and no live process has had a producer for it for so
    long. Without it they wait for ever.

    Threads may share a consumer. In a forked child it opens the channel again by itself.
    """

    _kind = "consumer"

    def __init__(
        self,
        channel: Union[str, int],
        *,
        region: Optional[str] = None,
        capacity: Optional[int] = None,
        disconnect_after: Optional[float] = None,
    ) -> None:
        _first_slice(disconnect_after)  # refuses a bad one
        self._disconnect_after = disconnect_after
        super().__init__(channel, region, capacity)

    def _open(self) -> None:
        # Of this process only, and before others can use the handle.
        self._local = threading.local()  # each thread's _Target
        # Messages that an exception from a signal handler kept from our caller.
        self._undelivered: Deque[Message] = deque()
        super()._open()

    def receive(self, timeout: Optional[float] = None) -> Optional[Message]:
        """Take the next message. Returns None if none came within timeout seconds.

        0 doesn't wait, and None waits for ever, unless the consumer has a disconnect_after.
        Ctrl-C ends the wait within about 0.1 seconds, and loses no message.

        Raises Corrupt if a message was unreadable. The next call goes on after it.
        """
        return self._read(True, timeout)

    def try_receive(self) -> Optional[Message]:
        """Take the next message if there is one, without waiting."""
        return self._read(True, 0)

    def peek(self, timeout: Optional[float] = 0) -> Optional[Message]:
        """Like receive, but leave the message in the channel, where another consumer can take
        it. Doesn't wait by default, and never raises Disconnected."""
        return self._read(False, timeout)

    def __iter__(self) -> Iterator[Message]:
        """Receive until the consumer is closed or, with disconnect_after, until the senders
        are gone."""
        while not self._closed:
            try:
                message = self.receive()
            except Disconnected:
                return
            except DMXPError as e:
                if e.code is None and self._closed:
                    return
                raise
            if message is not None:
                yield message

    async def receive_async(self, timeout: Optional[float] = None) -> Optional[Message]:
        """Like receive, for asyncio: other tasks run while it waits.

        Tasks, also of several event loops, and threads may share a consumer. If it is
        cancelled, also by asyncio.wait_for, it has taken no message.

        >>> import asyncio
        >>> async def main():
        ...     with Producer("greetings") as producer, Consumer("greetings") as consumer:
        ...         waiting = asyncio.ensure_future(consumer.receive_async())
        ...         await producer.send_async("hello")
        ...         print((await waiting).text())
        ...         print(await consumer.receive_async(timeout=0.01))
        >>> asyncio.run(main())
        hello
        None
        """
        millis = _first_slice(timeout)
        if time.monotonic() >= _turn.end:
            await _next_turn()
        # No await between taking a message and returning it: that could be cancelled.
        message = self._read(True, 0)
        if message is None and millis:
            from . import _async

            grace = self._disconnect_after if timeout is None else None
            message = await _async.message_line(self, grace).wait(self.try_receive, timeout)
            _turn.end = time.monotonic() + _TURN
        return message

    async def __aiter__(self) -> AsyncIterator[Message]:
        """Like the normal loop, for asyncio.

        >>> import asyncio
        >>> async def main():
        ...     with Consumer("jobs", disconnect_after=0) as jobs:
        ...         with Producer("jobs") as producer:
        ...             await producer.send_batch_async(["one", "two"])
        ...         async for message in jobs:
        ...             print(message.text())
        >>> asyncio.run(main())
        one
        two
        """
        while not self._closed:
            try:
                message = await self.receive_async()
            except Disconnected:
                return
            except DMXPError as e:
                if e.code is None and self._closed:
                    return
                raise
            if message is not None:
                yield message

    def _read(self, take: bool, timeout: Optional[float]) -> Optional[Message]:
        millis = _first_slice(timeout)
        message: Optional[Message] = None
        handle = self._acquire()
        # Taken out while in use, so that a signal handler can't write into it.
        target = self._local.__dict__.pop("target", None) or _Target()
        target.meta = Meta()
        try:
            try:
                if self._undelivered:
                    message = self._next_undelivered(take)
                if message is None:
                    call = (self._lib.dmxp_consumer_receive_ext if take
                            else self._lib.dmxp_consumer_peek_timeout)
                    message = target.read(call, handle, 0)
                    if message is None and millis:
                        message = self._wait(take, call, handle, target, timeout, millis)
            finally:
                self._release()
            self._local.target = target
            return message
        except BaseException:
            # A signal handler, such as the one for Ctrl-C, can raise an exception after any
            # step. If that was after a message was taken, which fills in its metadata, keep it
            # for the next call.
            if take and message is None and target.meta.timestamp_ns:
                message = target.message()
            if take and message is not None:
                self._undelivered.appendleft(message)
            raise

    def _next_undelivered(self, take: bool) -> Optional[Message]:
        try:
            return self._undelivered.popleft() if take else self._undelivered[0]
        except IndexError:  # another thread was faster
            return None

    def _wait(
        self,
        take: bool,
        call: Callable[..., int],
        handle: int,
        target: _Target,
        timeout: Optional[float],
        millis: int,
    ) -> Optional[Message]:
        deadline = math.inf if timeout is None else time.monotonic() + timeout
        grace = self._disconnect_after if take and timeout is None else None
        alone_since: Optional[float] = None
        # Python runs signal handlers in the main thread, after the library returns. If Ctrl-C
        # and a message come together, the program may end with the message already taken. So
        # there, only look while waiting, and take the message in a call that doesn't wait.
        look_first = take and threading.current_thread() is threading.main_thread()
        look = self._lib.dmxp_consumer_peek_timeout
        if look_first:
            # Messages often come close together, and looking first costs an extra call. So try
            # a little longer before that, as the library does before it sleeps.
            for _ in range(3):
                message = target.read(call, handle, 0)
                if message is not None:
                    return message
        while True:
            if look_first:
                code = look(handle, millis, None, c.byref(target.length), None)
                empty = code in (ERROR_EMPTY, ERROR_TIMEOUT)
                if not empty:  # An error comes again when we take it.
                    target.make_room()
                    message = target.read(call, handle, 0)
            else:
                message = target.read(call, handle, millis)
                empty = message is None
            if not empty and message is not None:
                return message
            if self._undelivered:
                message = self._next_undelivered(take)
                if message is not None:
                    return message
            if self._closed:
                raise self._closed_error()
            if empty and grace is not None:
                alone = self._lib.dmxp_consumer_disconnected(handle)
                if alone < 0:
                    raise error(alone)
                now = time.monotonic()
                alone_since = (now if alone_since is None else alone_since) if alone else None
                if alone_since is not None and now - alone_since >= grace:
                    raise disconnected()
            millis = _next_slice(deadline)
            if not millis:
                return None
