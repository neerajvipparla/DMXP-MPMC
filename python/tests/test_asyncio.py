"""Tests of the asyncio calls. Run them like test_dmxp.py."""

import asyncio
import collections
import functools
import gc
import multiprocessing
import os
import random
import signal
import subprocess
import sys
import threading
import time
import unittest
import weakref

from test_dmxp import Case, Limited, drain

import dmxp
from dmxp import ChannelFull, Consumer, Disconnected, DMXPError, Producer


def in_loop(test):
    """Run an async test method with asyncio.run."""
    @functools.wraps(test)
    def run(self):
        asyncio.run(test(self))
    return run


async def eventually(condition, limit=5):
    deadline = time.monotonic() + limit
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("still not so")
        await asyncio.sleep(0.01)


async def stop(*tasks):
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


class Pulse:
    """The longest time in which the event loop did nothing else."""

    async def __aenter__(self):
        self.longest = 0.0
        self.task = asyncio.ensure_future(self.beat())
        await asyncio.sleep(0)
        return self

    async def beat(self):
        last = time.monotonic()
        while True:
            await asyncio.sleep(0.001)
            now = time.monotonic()
            self.longest, last = max(self.longest, now - last), now

    async def __aexit__(self, *exc):
        await asyncio.sleep(0.002)
        await stop(self.task)


def lookers():
    return [t for t in threading.enumerate() if t.name == "dmxp-asyncio"]


class Receiving(Case):
    channel = "aio-receiving"

    @in_loop
    async def test_a_message_that_is_there(self):
        for data in (b"small", b"", b"x" * 100_000):
            self.producer.send(data)
            for timeout in (None, 0, 1):
                self.producer.send(data)
                message = await self.consumer.receive_async(timeout)
                self.assertEqual(message.data, data)
            self.assertEqual((await self.consumer.receive_async()).meta.sender_pid, os.getpid())

    @in_loop
    async def test_a_message_ends_the_wait(self):
        for timeout in (None, 10):
            for data in (b"late", b"late" * 20_000, b""):
                task = asyncio.ensure_future(self.consumer.receive_async(timeout))
                await asyncio.sleep(0.15)
                self.assertFalse(task.done())
                start = time.monotonic()
                self.producer.send(data)
                self.assertEqual((await task).data, data)
                self.assertLess(time.monotonic() - start, 1)

    @in_loop
    async def test_timeout(self):
        for timeout in (0.01, 0.35):
            start = time.monotonic()
            self.assertIsNone(await self.consumer.receive_async(timeout))
            self.assertTrue(timeout - 0.01 <= time.monotonic() - start < 2)
        start = time.monotonic()
        self.assertIsNone(await self.consumer.receive_async(0))
        self.assertLess(time.monotonic() - start, 0.05)
        for bad in (-1, float("nan")):
            with self.assertRaises(ValueError):
                await self.consumer.receive_async(bad)
        self.producer.send("x")
        self.assertEqual((await self.consumer.receive_async(float("inf"))).data, b"x")

    @in_loop
    async def test_async_for(self):
        got = []

        async def work():
            async for message in self.consumer:
                got.append(message.text())
                if message.text() == "last":
                    break

        task = asyncio.ensure_future(work())
        self.producer.send("first")
        await asyncio.sleep(0.15)
        self.producer.send_batch(["second", "last", "not ours"])
        await asyncio.wait_for(task, 5)
        self.assertEqual(got, ["first", "second", "last"])
        self.assertEqual(self.payload(0), b"not ours")

    @in_loop
    async def test_waiting_does_not_block_the_loop(self):
        async with Pulse() as pulse:
            await asyncio.gather(*[self.consumer.receive_async(0.5) for _ in range(20)])
        self.assertLess(pulse.longest, 0.15)

    @in_loop
    async def test_a_flood_of_messages_does_not_block_the_loop(self):
        # Without waiting there is nothing that makes a task pause by itself.
        done = []

        async def flood():
            end = time.monotonic() + 0.5
            while time.monotonic() < end:
                await self.producer.send_async(b"x" * 64)
                await self.consumer.receive_async()
            done.append(True)

        async with Pulse() as pulse:
            await flood()
        self.assertTrue(done)
        self.assertLess(pulse.longest, 0.15)

    @in_loop
    async def test_waiting_takes_no_processor_time(self):
        used = time.process_time()
        await asyncio.gather(*[self.consumer.receive_async(1) for _ in range(50)])
        self.assertLess(time.process_time() - used, 0.3)

    @in_loop
    async def test_many_waiting_tasks_take_one_thread(self):
        await eventually(lambda: not lookers())
        tasks = [asyncio.ensure_future(self.consumer.receive_async()) for _ in range(500)]
        await asyncio.sleep(0.3)
        self.assertEqual(len(lookers()), 1)
        for n in range(500):
            await self.producer.send_async(str(n))
        got = [int((await asyncio.wait_for(t, 5)).data) for t in tasks]
        self.assertEqual(sorted(got), list(range(500)))
        self.assertLessEqual(len(lookers()), 2)  # as in test_cancelling_leaves_few_threads
        await eventually(lambda: not lookers())

    @in_loop
    async def test_many_consumers_in_one_loop(self):
        consumers = [Consumer(f"aio-many-{n}") for n in range(30)]
        producers = [Producer(f"aio-many-{n}") for n in range(30)]
        for consumer in consumers:
            drain(consumer)
        tasks = [asyncio.ensure_future(c.receive_async(10)) for c in consumers]
        await asyncio.sleep(0.2)
        for n, producer in enumerate(producers):
            producer.send(str(n))
        self.assertEqual([int((await t).data) for t in tasks], list(range(30)))
        for handle in consumers + producers:
            handle.close()

    @in_loop
    async def test_an_unreadable_message_is_one_error(self):
        real = self.consumer._lib
        codes = [dmxp.ERROR_CORRUPT]

        class Damaged:
            def __getattr__(self, name):
                function = getattr(real, name)
                if name != "dmxp_consumer_receive_ext":
                    return function
                return lambda *args: codes.pop() if codes else function(*args)

        self.consumer._lib = Damaged()
        with self.assertRaises(dmxp.Corrupt):
            await self.consumer.receive_async()
        tasks = [asyncio.ensure_future(self.consumer.receive_async()) for _ in range(2)]
        await asyncio.sleep(0.15)
        codes.append(dmxp.ERROR_CORRUPT)
        self.producer.send_batch(["a", "b"])
        with self.assertRaises(dmxp.Corrupt):
            await asyncio.wait_for(tasks[0], 5)
        self.assertIn((await asyncio.wait_for(tasks[1], 5)).data, (b"a", b"b"))

    @in_loop
    async def test_no_thread_to_be_had(self):
        def refuse(*_):
            raise RuntimeError("can't start new thread")

        await eventually(lambda: not lookers())
        real, threading.Thread.start = threading.Thread.start, refuse
        try:
            with self.assertRaisesRegex(RuntimeError, "new thread"):
                await asyncio.wait_for(self.consumer.receive_async(), 5)
        finally:
            threading.Thread.start = real
        self.producer.send("x")
        self.assertEqual((await self.consumer.receive_async()).data, b"x")


class Cancelling(Case):
    """A cancelled receive has taken nothing. Every message is counted."""

    channel = "aio-cancelling"

    def flood(self, enough):
        """Send numbers in a thread until there are enough, and return how many. They come in
        bursts with pauses, which grow until even a slow receiver often has to wait."""
        def send():
            n, pause = 0, 0.0005
            while not enough(n):
                for _ in range(random.choice((1, 1, 1, 2, 30))):
                    self.producer.send(str(n).ljust(5000 if n % 50 == 0 else 8), None)
                    n += 1
                time.sleep(random.random() * pause)
                pause *= 1.0005
            return n
        return self.start(send)

    def often(self, ended, limit=12):
        """Enough of both, or as many as a slow machine manages in this time."""
        start = time.monotonic()

        def enough(_):
            least = min(ended["cancelled"], ended["received"])
            return least > 4000 or least > 100 and time.monotonic() - start > limit
        return enough

    async def count(self, receive, enough, tasks=8):
        """Run `receive(got)` in several tasks until enough was sent. Every message must be
        there once."""
        got = []
        sender = self.flood(enough)
        workers = [asyncio.ensure_future(receive(got)) for _ in range(tasks)]
        await eventually(lambda: not sender.is_alive(), 20)
        sent = sender.result()
        # None of the tasks may be stuck.
        await eventually(lambda: len(got) >= sent, 8)
        await stop(*workers)
        while True:
            left = await self.consumer.receive_async(0.2)
            if left is None:
                break
            got.append(int(left.data))
        self.assertEqual(sorted(got), list(range(sent)))

    @in_loop
    async def test_wait_for(self):
        ended = collections.Counter()

        async def receive(got):
            while True:
                try:
                    message = await asyncio.wait_for(
                        self.consumer.receive_async(), random.random() * 0.001)
                    got.append(int(message.data))
                    ended["received"] += 1
                except asyncio.TimeoutError:
                    ended["cancelled"] += 1

        await self.count(receive, self.often(ended))

    @in_loop
    async def test_cancel_at_any_moment(self):
        """Cancelled by another task, also just after it was woken."""
        ended = collections.Counter()

        async def one(got):
            # Nothing can happen between these two.
            got.append(int((await self.consumer.receive_async()).data))

        async def receive(got):
            while True:
                task = asyncio.ensure_future(one(got))
                try:
                    for _ in range(random.randrange(12)):
                        await asyncio.sleep(0)
                finally:
                    task.cancel()
                    await asyncio.wait([task])
                    ended["cancelled" if task.cancelled() else "received"] += 1

        await self.count(receive, self.often(ended))

    @in_loop
    async def test_cancel_when_the_message_comes(self):
        """The first in line is woken and, before it runs, cancelled. The next must get it."""
        for n in range(1000):
            first, second = [asyncio.ensure_future(self.consumer.receive_async())
                             for _ in range(2)]
            while not self.consumer._lines or len(line.waiting) < 2:
                await asyncio.sleep(0)
                line, = self.consumer._lines.values() or [None]
            self.producer.send(str(n))
            while len(line.waiting) == 2:
                await asyncio.sleep(0)
            # Woken a moment ago, in this round of the loop, so the task hasn't run yet.
            self.assertFalse(first.done())
            first.cancel()
            message = await asyncio.wait_for(second, 5)
            self.assertEqual(message.text(), str(n))
            self.assertTrue(first.cancelled())

    @in_loop
    async def test_with_normal_calls_at_the_same_time(self):
        taken = []
        over = threading.Event()

        def normal():
            while not over.is_set():
                message = self.consumer.receive(0.001)
                if message is not None:
                    taken.append(int(message.data))

        async def receive(got):
            while True:
                while taken:
                    got.append(taken.pop())
                try:
                    message = await asyncio.wait_for(
                        self.consumer.receive_async(), random.random() * 0.002)
                    got.append(int(message.data))
                except asyncio.TimeoutError:
                    pass

        threads = [self.start(normal) for _ in range(2)]
        try:
            await self.count(receive, lambda n: n > 4000)
        finally:
            over.set()
            for thread in threads:
                thread.result()

    @in_loop
    async def test_cancelling_leaves_few_threads(self):
        await eventually(lambda: not lookers())
        most = 0
        for _ in range(1500):
            try:
                await asyncio.wait_for(self.consumer.receive_async(), 0.0001)
            except asyncio.TimeoutError:
                pass
            most = max(most, len(lookers()))
        # A second one starts if the first has just reported, and isn't idle yet.
        self.assertLessEqual(most, 2)

    @unittest.skipUnless(hasattr(asyncio, "TaskGroup"), "needs Python 3.11")
    @in_loop
    async def test_task_group(self):
        for n in range(300):
            got = []

            async def receive():
                got.append((await self.consumer.receive_async()).data)

            async def fail():
                self.producer.send(str(n))
                await asyncio.sleep(random.random() * 0.0005)
                raise KeyError

            with self.assertRaises(BaseExceptionGroup):  # noqa: F821
                async with asyncio.TaskGroup() as group:
                    group.create_task(receive())
                    group.create_task(receive())
                    await asyncio.sleep(0)
                    group.create_task(fail())
            left = self.consumer.try_receive()
            self.assertEqual(got + ([left.data] if left else []), [str(n).encode()])

    def test_an_interrupted_receive_keeps_what_it_has_taken(self):
        """KeyboardInterrupt comes just after the message was taken by a woken task."""
        real = self.consumer._lib

        class Interrupting:
            def __getattr__(self, name):
                function = getattr(real, name)
                if name != "dmxp_consumer_receive_ext":
                    return function

                def call(*args):
                    code = function(*args)
                    if code == dmxp.SUCCESS:
                        raise KeyboardInterrupt
                    return code
                return call

        self.consumer._lib = Interrupting()
        timer = threading.Timer(0.2, self.producer.send, ["held"])
        timer.start()
        with self.assertRaises(KeyboardInterrupt):
            asyncio.run(self.consumer.receive_async())
        timer.join(5)
        self.consumer._lib = real
        self.assertEqual(asyncio.run(self.consumer.receive_async()).data, b"held")

    def test_an_interrupt_just_before_the_message_is_returned(self):
        async def main():
            task = asyncio.ensure_future(self.consumer.receive_async())
            while not self.consumer._lines:
                await asyncio.sleep(0)
            line, = self.consumer._lines.values()

            def interrupt():
                raise KeyboardInterrupt

            line._more = interrupt
            self.producer.send("held")
            await task

        with self.assertRaises(KeyboardInterrupt):
            asyncio.run(main())
        self.assertEqual(self.payload(0), b"held")


class SendingAsync(Limited):
    def setUp(self):
        super().setUp()
        self.producer = Producer("aio-sending", capacity=4)
        self.consumer = Consumer("aio-sending")
        self.addCleanup(self.producer.close)
        self.addCleanup(self.consumer.close)
        drain(self.consumer)
        self.addCleanup(drain, self.consumer)

    def fill(self):
        self.producer.send_batch(["x"] * 4)

    @in_loop
    async def test_what_is_sent(self):
        await self.producer.send_async("é")
        await self.producer.send_async(bytearray(b"bytes"), None)
        await self.producer.send_json_async({"a": [1, None]}, 1)
        self.assertEqual([self.consumer.receive(0).data for _ in range(3)],
                         ["é".encode(), b"bytes", b'{"a":[1,null]}'])
        await self.producer.send_batch_async(iter(["one", b"", b"x" * 50_000]))
        await self.producer.send_batch_async([])
        self.assertEqual([self.consumer.receive(0).data for _ in range(3)],
                         [b"one", b"", b"x" * 50_000])
        for call in (lambda: self.producer.send_async(5),
                     lambda: self.producer.send_json_async(object()),
                     lambda: self.producer.send_batch_async("text")):
            with self.assertRaises(TypeError):
                await call()
        with self.assertRaises(dmxp.MessageTooLarge):
            await self.producer.send_async(bytes(200 * 1024 * 1024))
        self.assertIsNone(self.consumer.try_receive())

    @in_loop
    async def test_full(self):
        self.fill()
        for call, least, most in (
            (lambda: self.producer.send_async(b"m", 0), 0, 0.05),
            (lambda: self.producer.send_async(b"m", timeout=0.25), 0.25, 1),
            (lambda: self.producer.send_json_async(1, timeout=0.25), 0.25, 1),
            (lambda: self.producer.send_batch_async([b"m"], timeout=0.25), 0.25, 1),
            (lambda: self.producer.send_async(b"m"), 5, 7),
        ):
            start = time.monotonic()
            async with Pulse() as pulse:
                with self.assertRaisesRegex(ChannelFull, "full") as raised:
                    await call()
            self.assertEqual(raised.exception.code, dmxp.ERROR_CHANNEL_FULL)
            self.assertTrue(least - 0.01 <= time.monotonic() - start < most + 0.1)
            self.assertLess(pulse.longest, 0.15)
        with self.assertRaises(ValueError):
            await self.producer.send_async("x", -1)
        for _ in range(4):
            self.assertEqual(self.consumer.receive(0).data, b"x")
        self.assertIsNone(self.consumer.receive(0), "a send that failed sent something")

    @in_loop
    async def test_waits_for_room(self):
        for call in (lambda: self.producer.send_async("y"),
                     lambda: self.producer.send_async("y", None),
                     lambda: self.producer.send_batch_async(["y"], None)):
            self.fill()
            task = asyncio.ensure_future(call())
            await asyncio.sleep(0.1)
            self.assertFalse(task.done())
            self.consumer.receive(0)
            self.assertIsNone(await asyncio.wait_for(task, 1))
            self.assertEqual([self.consumer.receive(0).data for _ in range(4)],
                             [b"x"] * 3 + [b"y"])

    @in_loop
    async def test_many_waiting_senders_keep_their_order(self):
        self.fill()
        used = time.process_time()
        tasks = [asyncio.ensure_future(self.producer.send_async(str(n), None))
                 for n in range(300)]
        await asyncio.sleep(0.5)
        self.assertLess(time.process_time() - used, 0.25, "each one polls")
        got = [(await self.consumer.receive_async(5)).data for _ in range(304)]
        self.assertEqual(got, [b"x"] * 4 + [str(n).encode() for n in range(300)])
        await asyncio.gather(*tasks)

    @in_loop
    async def test_a_waiting_batch_holds_up_nothing_smaller(self):
        self.producer.send_batch(["x"] * 4)
        big = asyncio.ensure_future(self.producer.send_batch_async(["b"] * 4, None))
        await asyncio.sleep(0.01)
        small = [asyncio.ensure_future(self.producer.send_batch_async(["s"] * 2, None)),
                 asyncio.ensure_future(self.producer.send_async("s", None))]
        await asyncio.sleep(0.01)
        for _ in range(3):
            self.consumer.receive(0)
        await asyncio.wait_for(asyncio.gather(*small), 2)
        self.assertFalse(big.done())
        await stop(big)
        start = time.monotonic()
        with self.assertRaises(DMXPError) as raised:
            await self.producer.send_batch_async(["x"] * 5, timeout=None)
        self.assertEqual(raised.exception.code, dmxp.ERROR_INVALID_ARG)
        self.assertLess(time.monotonic() - start, 1)

    @in_loop
    async def test_cancelled_means_not_sent(self):
        sent, got = [], []
        ended = collections.Counter()

        async def send(k):
            for n in range(k, 6000, 6):
                try:
                    await asyncio.wait_for(self.producer.send_async(str(n), None),
                                           random.random() * 0.002)
                    sent.append(n)
                    ended["sent"] += 1
                except asyncio.TimeoutError:
                    ended["cancelled"] += 1

        over = threading.Event()

        def receive():
            while True:
                message = self.consumer.receive(0.05)
                if message is not None:
                    got.append(int(message.data))
                    time.sleep(0.0003)
                elif over.is_set():
                    return

        receiver = self.start(receive)
        await asyncio.gather(*[send(k) for k in range(6)])
        over.set()
        receiver.result()
        self.assertEqual(sorted(got), sorted(sent))
        self.assertGreater(ended["cancelled"], 1000)
        self.assertGreater(ended["sent"], 500)

    @in_loop
    async def test_close_ends_the_wait(self):
        self.fill()
        tasks = [asyncio.ensure_future(self.producer.send_async("y", None)) for _ in range(20)]
        await asyncio.sleep(0.05)
        start = time.monotonic()
        self.producer.close()
        for task in tasks:
            with self.assertRaisesRegex(DMXPError, "closed"):
                await task
        self.assertLess(time.monotonic() - start, 1)
        with self.assertRaisesRegex(DMXPError, "closed"):
            await self.producer.send_async("y")


class Ending(Case):
    channel = "aio-ending"

    @in_loop
    async def test_disconnect_after(self):
        with Consumer(self.channel, disconnect_after=0.4) as consumer:
            self.producer.send("last")
            self.producer.close()
            self.assertEqual((await consumer.receive_async()).data, b"last")
            start = time.monotonic()
            limited = asyncio.ensure_future(consumer.receive_async(1))
            tasks = [asyncio.ensure_future(consumer.receive_async()) for _ in range(3)]
            await asyncio.sleep(0.2)
            late = asyncio.ensure_future(consumer.receive_async())
            for task in tasks:
                with self.assertRaises(Disconnected) as raised:
                    await task
            self.assertEqual(raised.exception.code, dmxp.ERROR_DISCONNECTED)
            self.assertTrue(0.39 <= time.monotonic() - start < 3)
            with self.assertRaises(Disconnected):
                await late
            self.assertGreaterEqual(time.monotonic() - start, 0.59)
            self.assertIsNone(await limited, "a call with a limit never reports it")

    @in_loop
    async def test_a_restarting_producer_is_waited_for(self):
        with Consumer(self.channel, disconnect_after=1.5) as consumer:
            self.producer.close()
            task = asyncio.ensure_future(consumer.receive_async())
            await asyncio.sleep(0.7)
            with Producer(self.channel) as back:
                await asyncio.sleep(1)
                self.assertFalse(task.done())
                back.send("back")
                self.assertEqual((await task).data, b"back")

    @in_loop
    async def test_the_loop_ends_when_the_senders_are_gone(self):
        with Consumer(self.channel, disconnect_after=0) as consumer:
            self.producer.send_batch(["abc"] * 3)
            self.producer.close()
            self.assertEqual([m.text() async for m in consumer], ["abc"] * 3)

    @in_loop
    async def test_close_ends_the_wait(self):
        async def texts():
            return [m.text() async for m in self.consumer]

        waiting = [asyncio.ensure_future(self.consumer.receive_async(t)) for t in (None, 60) * 5]
        loops = [asyncio.ensure_future(texts()) for _ in range(5)]
        await asyncio.sleep(0.2)
        start = time.monotonic()
        self.consumer.close()
        for task in waiting:
            with self.assertRaisesRegex(DMXPError, "closed"):
                await asyncio.wait_for(task, 5)
        self.assertEqual(await asyncio.gather(*loops), [[]] * 5)
        self.assertLess(time.monotonic() - start, 1)
        await eventually(lambda: self.consumer._ptr is None)  # freed
        with self.assertRaisesRegex(DMXPError, "closed"):
            await self.consumer.receive_async()
        self.assertEqual(await texts(), [])

    def test_close_during_traffic(self):
        async def use(call):
            while True:
                try:
                    await call()
                except ChannelFull:
                    pass
                except DMXPError as e:
                    return str(e)

        async def once():
            producer, consumer = Producer(self.channel), Consumer(self.channel)
            tasks = [asyncio.ensure_future(use(call)) for call in
                     [lambda: producer.send_async(b"x" * 2000, 0.01)] * 2 +
                     [lambda: consumer.receive_async(0.01)] * 2]
            await asyncio.sleep(0.01)
            producer.close()
            consumer.close()
            for text in await asyncio.gather(*tasks):
                self.assertIn("closed", text)

        for _ in range(30):
            asyncio.run(once())


class Loops(Case):
    """Several event loops in one process."""

    channel = "aio-loops"

    def test_one_after_the_other(self):
        async def main(n):
            waiting = asyncio.ensure_future(self.consumer.receive_async())
            await asyncio.sleep(0.02)
            self.producer.send(str(n))
            return (await waiting).data

        for n in range(20):
            self.assertEqual(asyncio.run(main(n)), str(n).encode())

    def test_a_loop_that_stopped_holds_up_nobody(self):
        async def wait():
            task = asyncio.ensure_future(self.consumer.receive_async())
            await asyncio.sleep(0.05)
            return task

        stopped = asyncio.new_event_loop()
        try:
            task = stopped.run_until_complete(wait())  # its task still waits
            deadline = time.monotonic() + 5
            while lookers() and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertEqual(lookers(), [], "a thread looks for a loop that doesn't run")
            self.producer.send("for another loop")
            time.sleep(0.2)
            self.assertEqual(asyncio.run(self.consumer.receive_async(5)).data,
                             b"for another loop")

            async def wait_and_send():
                waiting = asyncio.ensure_future(self.consumer.receive_async(5))
                await asyncio.sleep(0.05)
                self.producer.send("again")
                return (await waiting).data

            self.assertEqual(asyncio.run(wait_and_send()), b"again")
            # And when it goes on, so does its task.
            self.producer.send("for the first")
            message = stopped.run_until_complete(asyncio.wait_for(task, 5))
            self.assertEqual(message.data, b"for the first")
        finally:
            stopped.close()

    def test_a_loop_that_was_closed(self):
        loop = asyncio.new_event_loop()
        task = loop.create_task(self.consumer.receive_async())
        loop.run_until_complete(asyncio.sleep(0.05))
        loop.close()
        task._log_destroy_pending = False
        self.producer.send("x")
        self.assertEqual(asyncio.run(self.consumer.receive_async(5)).data, b"x")

    def test_in_different_threads(self):
        count, loops = 3000, 4
        got = []

        async def main():
            async def work():
                while True:
                    message = await self.consumer.receive_async()
                    if message.data == b"stop":
                        return
                    got.append(int(message.data))
            await asyncio.gather(*[work() for _ in range(5)])

        threads = [self.start(asyncio.run, main()) for _ in range(loops)]
        for n in range(count):
            self.producer.send(str(n))
            if n % 100 == 0:
                time.sleep(0.002)
        for _ in range(loops * 5):
            self.producer.send("stop")
        for thread in threads:
            self.assertIsNone(thread.result())
        self.assertEqual(sorted(got), list(range(count)))

    def test_nothing_is_left_behind(self):
        consumer = Consumer(self.channel)
        loops = []

        async def main():
            loops.append(weakref.ref(asyncio.get_running_loop()))
            await consumer.receive_async(0.01)
            try:
                await asyncio.wait_for(consumer.receive_async(), 0.01)
            except asyncio.TimeoutError:
                pass

        for _ in range(3):
            asyncio.run(main())
        time.sleep(0.3)
        gc.collect()
        self.assertEqual(consumer._lines, {})
        self.assertEqual([loop() for loop in loops], [None] * 3)
        seen = weakref.ref(consumer)
        del consumer
        gc.collect()
        self.assertIsNone(seen())


def run_child(target, writer):
    try:
        result = target()
    except BaseException as e:
        result = repr(e)
    writer.send(result)


# A process that ends while tasks wait, in the way that the argument names.
LEAVE = """
import asyncio, os, signal, sys, dmxp
how, channel = sys.argv[1:]

async def main():
    consumer = dmxp.Consumer(channel)
    if how == "loop":
        print("ready", flush=True)
        async for message in consumer:
            print(message.text(), flush=True)
    tasks = [asyncio.ensure_future(consumer.receive_async()) for _ in range(5)]
    await asyncio.sleep(0.05)
    if how == "error":
        raise SystemExit(3)

try:
    asyncio.run(main())
except KeyboardInterrupt:
    print("stopped")
"""


class ProcessesAsync(Case):
    channel = "aio-processes"

    def leave(self, how):
        child = subprocess.Popen([sys.executable, "-c", LEAVE, how, self.channel],
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.addCleanup(child.stdout.close)
        self.addCleanup(child.stderr.close)
        self.addCleanup(child.wait)
        self.addCleanup(child.kill)
        return child

    def test_waiting_does_not_keep_the_interpreter(self):
        for how, code in (("return", 0), ("error", 3)) * 5:
            start = time.monotonic()
            child = self.leave(how)
            out, err = child.communicate(timeout=10)
            self.assertEqual(child.returncode, code)
            self.assertEqual((out, err), ("", ""))
            self.assertLess(time.monotonic() - start, 3)

    def test_ctrl_c(self):
        for together in (False, True) * 8:
            child = self.leave("loop")
            self.assertEqual(child.stdout.readline(), "ready\n")
            time.sleep(0.1)
            start = time.monotonic()
            if together:
                child.send_signal(signal.SIGSTOP)
                self.producer.send("one")
            child.send_signal(signal.SIGINT)
            child.send_signal(signal.SIGCONT)
            out, err = child.communicate(timeout=5)
            self.assertEqual((out.replace("one\n", ""), err), ("stopped\n", ""))
            self.assertLess(time.monotonic() - start, 1)
            # The program had it, or it is still there.
            left = self.consumer.try_receive()
            self.assertEqual(out.count("one") + (left is not None), together)

    @in_loop
    async def test_fork_while_tasks_wait(self):
        async def child_main():
            waiting = asyncio.ensure_future(self.consumer.receive_async(5))
            await asyncio.sleep(0.05)
            await self.producer.send_async("in the child")
            return (await waiting).data

        # The child has no thread of its parent's, and must not wait for one.
        ours = asyncio.ensure_future(self.consumer.receive_async(0.2))
        await asyncio.sleep(0.05)
        self.assertIsNone(await ours)
        ours = asyncio.ensure_future(Consumer("aio-processes-other").receive_async())
        await asyncio.sleep(0.05)
        context = multiprocessing.get_context("fork")
        reader, writer = context.Pipe(duplex=False)
        child = context.Process(target=run_child, args=(lambda: asyncio.run(child_main()), writer))
        child.start()
        self.addCleanup(reader.close)
        self.addCleanup(writer.close)
        await eventually(reader.poll, 10)
        self.assertEqual(reader.recv(), b"in the child")
        child.join(5)
        self.assertEqual(child.exitcode, 0)
        with Producer("aio-processes-other") as other:
            other.send("for the parent")
            self.assertEqual((await asyncio.wait_for(ours, 5)).data, b"for the parent")


if __name__ == "__main__":
    unittest.main()
