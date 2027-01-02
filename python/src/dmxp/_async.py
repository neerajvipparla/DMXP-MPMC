"""How asyncio tasks wait. Loaded when the first one has to, because asyncio loads slowly.

The library can only block a thread. So a thread waits for the tasks, but it only looks: the
task takes the message itself, with no `await` between that and its return. A task that is
cancelled while it waits has therefore taken nothing, and only its turn has to be passed on.
"""

from __future__ import annotations

import asyncio
import ctypes as c
import math
import os
import threading
import time
from collections import OrderedDict
from queue import Empty, SimpleQueue
from typing import TYPE_CHECKING, Any, Callable, Dict, Generic, Hashable, List, Optional, TypeVar

from ._ffi import ERROR_EMPTY, ERROR_TIMEOUT, DMXPError, disconnected, error

if TYPE_CHECKING:
    from . import Consumer, Message, Producer

T = TypeVar("T")

# Why a task was woken, if not for an exception that it should raise.
_TURN = "its turn"
_TIME_UP = "its time is up"

# Pauses between attempts to send to a full channel, in seconds.
_FIRST_PAUSE = 0.00005
_LONGEST_PAUSE = 0.001
# For so many milliseconds a thread looks for a message before it checks whether to go on.
_SLICE_MS = 100
# How many seconds a thread stays for its next job.
_LINGER = 1.0


class Line(Generic[T]):
    """The tasks of one event loop that wait for the same thing.

    One look is under way for all of them, by a thread or a timer. When it ends, the first in
    line gets its turn: it makes an attempt, which never waits, and whatever comes of that, sees
    to it that somebody looks for the others.

    Only the loop's own thread uses a line. A looking thread reads `loop` and `waiting`.
    """

    def __init__(self, lines: Dict[Any, Any], key: Hashable) -> None:
        self.loop = asyncio.get_running_loop()
        # With the time.monotonic() at which each task began to wait.
        self.waiting: OrderedDict[asyncio.Future[Any], float] = OrderedDict()
        self._users = 0  # calls of wait()
        self._looking = False
        self._lines = lines  # where it is, under this key, while it is in use
        self._key = key

    def _look(self) -> None:
        """Arrange that _looked is called in the loop."""
        raise NotImplementedError

    def _more(self) -> None:
        """An attempt was successful, so the next may be too."""
        self._wake()

    def _give_back(self, result: T) -> None:
        """An exception keeps the result of an attempt from the caller."""

    async def wait(self, attempt: Callable[[], Optional[T]], timeout: Optional[float]
                   ) -> Optional[T]:
        """Wait until an attempt returns something. None if the time is over."""
        start = time.monotonic()
        deadline = math.inf if timeout is None else start + timeout
        why: object = None
        result: Optional[T] = None
        self._users += 1
        try:
            while True:
                future = self.loop.create_future()
                self.waiting[future] = start
                if why is _TURN:  # It was the first, and somebody else was faster.
                    self.waiting.move_to_end(future, last=False)
                timer = None
                if deadline != math.inf:
                    timer = self.loop.call_later(
                        max(0.0, deadline - time.monotonic()), _set, future, _TIME_UP)
                try:
                    self._go_on()
                    why = await future
                    result = attempt()
                finally:
                    self.waiting.pop(future, None)
                    if timer is not None:
                        timer.cancel()
                    if result is None:
                        self._go_on()
                    else:
                        self._more()
                if result is not None or why is _TIME_UP:
                    return result
                if isinstance(why, BaseException):
                    raise why
        except BaseException:  # After an attempt that is only Ctrl-C.
            if result is not None:
                self._give_back(result)
            raise
        finally:
            self._users -= 1
            self._leave_if_unused()

    def _go_on(self) -> None:
        """If tasks wait, somebody must be looking."""
        if self.waiting and not self._looking and not self.loop.is_closed():
            try:
                self._look()
                self._looking = True
            except RuntimeError as e:  # no thread to be had
                self._wake(e)

    def _looked(self) -> None:
        self._looking = False
        self._wake()
        self._leave_if_unused()

    def _wake(self, why: object = _TURN) -> None:
        """Wake the first in line."""
        while self.waiting:
            future, _ = self.waiting.popitem(last=False)
            if _set(future, why):
                return

    def _leave_if_unused(self) -> None:
        if not self._users and not self._looking:
            self._lines.pop(self._key, None)


def _set(future: asyncio.Future[Any], why: object) -> bool:
    if future.done():  # cancelled, or its time is up
        return False
    future.set_result(why)
    return True


class RoomLine(Line[bool]):
    """Tasks that wait for room for the same number of messages."""

    _pause = _FIRST_PAUSE

    def _look(self) -> None:
        # There is nothing to look at without sending. So the first in line just tries again.
        self.loop.call_later(self._pause, self._looked)
        self._pause = min(2 * self._pause, _LONGEST_PAUSE)

    def _more(self) -> None:
        self._pause = _FIRST_PAUSE
        self._wake()


class MessageLine(Line["Message"]):
    """Tasks that wait for a message. With grace, they also end with Disconnected once there is
    no producer for so many seconds."""

    def __init__(self, lines: Dict[Any, Any], key: Hashable, consumer: Consumer,
                 grace: Optional[float]) -> None:
        super().__init__(lines, key)
        self._consumer = consumer
        self._grace = grace
        self._alone_since: Optional[float] = None

    def _give_back(self, result: Message) -> None:
        self._consumer._undelivered.appendleft(result)

    def _look(self) -> None:
        _in_thread(self._look_in_thread)

    def _look_in_thread(self) -> None:
        then: Callable[[], None] = self._looked
        try:
            # A loop that has stopped may never go on, and then needs no thread. If it does, it
            # first calls what we leave there, and somebody looks again.
            while self.waiting and self.loop.is_running() and not self._consumer._undelivered:
                alone = self._look_once()
                if alone is None:
                    break
                if self._grace is not None:
                    then = self._alone if alone else self._not_alone
                    break
        except DMXPError as e:  # It is closed, for example.
            failure = e
            then = lambda: self._failed(failure)
        try:
            self.loop.call_soon_threadsafe(then)
        except RuntimeError:  # The loop is closed.
            self._lines.pop(self._key, None)

    def _look_once(self) -> Optional[bool]:
        """None if there is a message, or an error that the one who takes it will get. Otherwise
        whether the producers are gone, if that matters."""
        length = c.c_size_t()
        handle = self._consumer._acquire()
        try:
            lib = self._consumer._lib
            code = lib.dmxp_consumer_peek_timeout(handle, _SLICE_MS, None, c.byref(length), None)
            if code not in (ERROR_EMPTY, ERROR_TIMEOUT):
                return None
            # Opens files, so the loop's thread shouldn't do it.
            alone = 0 if self._grace is None else lib.dmxp_consumer_disconnected(handle)
            if alone < 0:
                raise error(alone)
            return bool(alone)
        finally:
            self._consumer._release()

    def _failed(self, why: DMXPError) -> None:
        self._looking = False
        self._wake(why)
        self._leave_if_unused()

    def _not_alone(self) -> None:
        self._alone_since = None
        self._looking = False
        self._go_on()
        self._leave_if_unused()

    def _alone(self) -> None:
        now = time.monotonic()
        since = self._alone_since = now if self._alone_since is None else self._alone_since
        for future, start in list(self.waiting.items()):
            if now - max(since, start) >= (self._grace or 0):
                del self.waiting[future]
                _set(future, disconnected())
        self._looking = False
        self._go_on()
        self._leave_if_unused()


def room_line(producer: Producer, count: int) -> RoomLine:
    """The line for as many messages. A large batch must not hold up what would fit."""
    key = (asyncio.get_running_loop(), count)
    line = producer._lines.get(key)
    if line is None:
        line = producer._lines[key] = RoomLine(producer._lines, key)
    return line  # type: ignore[return-value]


def message_line(consumer: Consumer, grace: Optional[float]) -> MessageLine:
    """Separate for those that want to know whether the producers are gone."""
    key = (asyncio.get_running_loop(), grace is None)
    line = consumer._lines.get(key)
    if line is None:
        line = consumer._lines[key] = MessageLine(consumer._lines, key, consumer, grace)
    return line  # type: ignore[return-value]


# Threads without a job: where each one gets its next.
_idle: List[SimpleQueue[Callable[[], None]]] = []
_idle_lock = threading.Lock()


def _after_fork_in_child() -> None:
    global _idle, _idle_lock
    _idle = []
    _idle_lock = threading.Lock()


os.register_at_fork(after_in_child=_after_fork_in_child)


def _in_thread(job: Callable[[], None]) -> None:
    """Run it in a thread that doesn't keep the program from ending."""
    with _idle_lock:
        if _idle:
            _idle.pop().put(job)
            return
    threading.Thread(target=_work, args=(job,), name="dmxp-asyncio", daemon=True).start()


def _work(job: Optional[Callable[[], None]]) -> None:
    jobs: SimpleQueue[Callable[[], None]] = SimpleQueue()
    while job is not None:
        job()
        job = None  # It would keep the consumer alive.
        with _idle_lock:
            _idle.append(jobs)
        try:
            job = jobs.get(timeout=_LINGER)
        except Empty:
            with _idle_lock:
                if jobs in _idle:
                    _idle.remove(jobs)
                    return
            job = jobs.get()  # It came at the last moment.
