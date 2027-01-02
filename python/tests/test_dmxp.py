"""Tests of the dmxp package. They use the region DMXP_REGION, or one of their own.

    python3 -m unittest discover -s python/tests      # with dmxp installed

Prefix PYTHONPATH=python/src to test the checkout instead.
"""

import doctest
import faulthandler
import hashlib
import inspect
import multiprocessing
import os
import pickle
import pwd
import shutil
import signal
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path

import _posixshmem

# The number is the version of the memory layout: an older region can't be opened.
os.environ.setdefault("DMXP_REGION", "dmxp-tests-4")

import dmxp
from dmxp import ChannelFull, Consumer, Disconnected, DMXPError, Producer

LIMIT = 30  # seconds; a test that takes longer ends the whole run with a traceback


def drain(consumer):
    while consumer.try_receive() is not None:
        pass


class Limited(unittest.TestCase):
    def setUp(self):
        faulthandler.dump_traceback_later(LIMIT, exit=True)
        self.addCleanup(faulthandler.cancel_dump_traceback_later)

    def start(self, target, *args):
        """Run target in a thread. The result has what it returned or raised."""
        outcome = []

        def run():
            try:
                outcome.append(target(*args))
            except BaseException as e:
                outcome.append(e)

        thread = threading.Thread(target=run, daemon=True)
        thread.start()

        def result(timeout=10):
            thread.join(timeout)
            self.assertFalse(thread.is_alive(), "still waiting")
            return outcome[0]

        thread.result = result
        return thread


class Case(Limited):
    channel = "messages"

    def setUp(self):
        super().setUp()
        self.producer = Producer(self.channel)
        self.consumer = Consumer(self.channel)
        self.addCleanup(self.producer.close)
        self.addCleanup(self.consumer.close)
        drain(self.consumer)  # left over from an earlier run

    def payload(self, timeout=5):
        message = self.consumer.receive(timeout)
        self.assertIsNotNone(message)
        return message.data


class Messages(Case):
    def test_small(self):
        for data, expected in [(b"a\0b", b"a\0b"), ("é", "é".encode()), (b"", b""),
                               (bytearray(b"xy"), b"xy"), (memoryview(b"mv"), b"mv")]:
            self.producer.send(data)
            self.assertEqual(self.payload(), expected)

    def test_message(self):
        self.producer.send("é")
        message = self.consumer.receive()
        self.assertEqual((message.data, message.text()), ("é".encode(), "é"))
        self.assertEqual((bytes(message), len(message)), ("é".encode(), 2))
        self.assertIn("é".encode().__repr__(), repr(message))
        self.producer.send(b"")
        message = self.consumer.receive()
        self.assertEqual(len(message), 0)
        self.assertTrue(message, "an empty message must not look like none")

    def test_metadata(self):
        self.producer.send(b"abc")
        meta = self.consumer.receive(1).meta
        self.assertEqual((meta.payload_len, meta.sender_pid), (3, os.getpid()))
        self.assertLess(abs(meta.timestamp_ns / 1e9 - time.time()), 10)

    def test_json(self):
        for value in ({"id": 7, "text": "é", "list": [1.5, None, True]}, [], "x", 0, None):
            self.producer.send_json(value)
            self.assertEqual(self.consumer.receive(1).json(), value)
        for bad in (float("nan"), object()):  # NaN isn't JSON, so other languages refuse it
            with self.assertRaises((TypeError, ValueError)):
                self.producer.send_json(bad)
        self.producer.send("not json")
        with self.assertRaises(ValueError):
            self.consumer.receive(1).json()

    def test_large(self):
        for size in (4096, 4097, 1_000_000, 8_000_000, 100):
            data = os.urandom(size)
            self.producer.send(data)
            self.assertEqual(self.consumer.peek().data, data)
            self.assertEqual(self.payload(), data)

    def test_batch(self):
        messages = [b"one", b"", b"x" * 100_000, "four"]
        self.producer.send_batch(iter(messages))
        self.producer.send_batch([])
        self.assertEqual([self.payload() for _ in messages],
                         [b"one", b"", b"x" * 100_000, b"four"])
        self.assertIsNone(self.consumer.try_receive())
        for not_a_list in ("text", b"bytes"):
            with self.assertRaises(TypeError):
                self.producer.send_batch(not_a_list)

    def test_peek_leaves_the_message(self):
        self.assertIsNone(self.consumer.peek())
        self.producer.send(b"p")
        self.assertEqual(self.consumer.peek(1).data, b"p")
        self.assertEqual(self.payload(), b"p")

    def test_examples_in_the_documentation(self):
        failed, tried = doctest.testmod(dmxp)
        self.assertEqual(failed, 0)
        self.assertGreaterEqual(tried, 5)
        for public in (Producer, Consumer):
            self.assertIn(">>> ", public.__doc__)

    def test_everything_public_is_documented(self):
        for name in dmxp.__all__:
            item = getattr(dmxp, name)
            if not callable(item):
                continue
            self.assertTrue(item.__doc__, name)
            members = [item] if inspect.isfunction(item) else [
                m for n, m in inspect.getmembers(item, inspect.isfunction)
                if not n.startswith("_") or n in ("__init__", "__iter__")]
            for member in members:
                if member.__module__.startswith("dmxp"):
                    self.assertTrue(member.__doc__ or member.__name__ == "__init__", member)
                    self.assertIn("return", member.__annotations__, member)


class Names(Limited):
    def test_numbers_and_names(self):
        with Consumer(7) as consumer, Producer("7") as producer:
            drain(consumer)
            producer.send("same")
            message = consumer.receive(1)
            self.assertEqual((message.text(), message.meta.channel_id), ("same", 7))

    def test_a_named_channel_cannot_be_opened_by_number(self):
        with Consumer("names") as consumer, Producer("names") as producer:
            drain(consumer)
            producer.send("x")
            number = consumer.receive(1).meta.channel_id
            for kind in (Producer, Consumer):
                with self.assertRaisesRegex(DMXPError, '"names"') as raised:
                    kind(number)
                self.assertEqual(raised.exception.code, dmxp.ERROR_INVALID_ARG)
            self.assertGreaterEqual(dmxp.grow_channel(number, 2), 1024)

    def test_bad_names(self):
        for kind in (Producer, Consumer):
            for bad in ("", " a", "x" * 65, "a\nb", "256"):
                with self.assertRaises(DMXPError) as raised:
                    kind(bad)
                self.assertEqual(raised.exception.code, dmxp.ERROR_INVALID_ARG, bad)
            # -7 must not become the name "-7", nor "a\0b" the name "a".
            for bad in (-7, 256, 2**32 + 1, "a\0b", "\ud800"):
                with self.assertRaises(ValueError):
                    kind(bad)
            for bad in (None, 1.0, b"jobs"):
                with self.assertRaises(TypeError):
                    kind(bad)
            with self.assertRaises(DMXPError):
                kind("a", region="")
            with self.assertRaises(ValueError):
                kind("a", region="b\0c")


class Timeouts(Case):
    channel = "timeouts"

    def test_seconds(self):
        for read in (self.consumer.receive, self.consumer.peek):
            for call in (read, lambda limit: self.start(read, limit).result()):
                start = time.monotonic()
                self.assertIsNone(call(0.35))
                self.assertTrue(0.34 <= time.monotonic() - start < 3)

    def test_zero_does_not_wait(self):
        for call in (lambda: self.consumer.receive(0), self.consumer.try_receive,
                     self.consumer.peek):
            start = time.monotonic()
            self.assertIsNone(call())
            self.assertLess(time.monotonic() - start, 0.05)

    def test_message_ends_the_wait(self):
        for read in (self.consumer.peek, self.consumer.receive):
            for timeout in (10, None):
                for call in (read, lambda limit: self.start(read, limit).result()):
                    timer = threading.Timer(0.25, self.producer.send, [b"late" * 2000])
                    timer.start()
                    start = time.monotonic()
                    self.assertEqual(call(timeout).data, b"late" * 2000)
                    self.assertLess(time.monotonic() - start, 5)
                    timer.join(5)
                    drain(self.consumer)

    def test_waiting_takes_no_processor_time(self):
        with Producer("timeouts-full", capacity=2) as producer:
            try:
                producer.send_batch(["x", "x"], timeout=0)
            except ChannelFull:
                pass
            for wait in (lambda: self.consumer.receive(1), lambda: producer.send("x", 1)):
                used = time.process_time()
                try:
                    wait()
                except ChannelFull:
                    pass
                self.assertLess(time.process_time() - used, 0.3)

    def test_bad_timeouts(self):
        for timeout in (-1, float("nan")):
            for call in (lambda t: self.consumer.receive(t), lambda t: self.consumer.peek(t),
                         lambda t: self.producer.send("x", t),
                         lambda t: self.producer.send_json(1, t),
                         lambda t: self.producer.send_batch(["x"], t),
                         lambda t: Consumer(self.channel, disconnect_after=t)):
                with self.assertRaises(ValueError):
                    call(timeout)
        self.assertIsNone(self.consumer.try_receive())


class Disconnecting(Case):
    channel = "disconnecting"

    def test_a_receive_waits_for_ever_by_default(self):
        self.producer.close()
        waiting = self.start(self.consumer.receive)
        time.sleep(0.7)
        with Producer(self.channel) as back:
            back.send(b"back")
            self.assertEqual(waiting.result().data, b"back")

    def test_disconnect_after(self):
        for in_thread in (False, True):
            with Consumer(self.channel, disconnect_after=0.4) as consumer:
                with Producer(self.channel) as producer:
                    self.producer.close()
                    producer.send(b"last")
                self.assertEqual(consumer.receive().data, b"last")
                start = time.monotonic()
                with self.assertRaises(Disconnected) as raised:
                    if in_thread:
                        raise self.start(consumer.receive).result()
                    consumer.receive()
                self.assertEqual(raised.exception.code, dmxp.ERROR_DISCONNECTED)
                self.assertTrue(0.4 <= time.monotonic() - start < 3)
                # The handle stays usable, and a call with a limit never reports it.
                self.assertIsNone(consumer.receive(0.6))
                self.assertIsNone(consumer.peek(0.6))

    def test_a_restarting_producer_is_waited_for(self):
        with Consumer(self.channel, disconnect_after=2) as consumer:
            self.producer.close()
            back = []

            def restart():
                back.append(Producer(self.channel))
                back[0].send(b"back")

            timer = threading.Timer(0.7, restart)
            timer.start()
            self.assertEqual(consumer.receive().data, b"back")
            timer.join(5)
            back[0].close()

    def test_loop_ends_when_the_senders_are_gone(self):
        with Consumer(self.channel, disconnect_after=0) as consumer:
            self.producer.send_batch("abc".split() * 3)
            self.producer.close()
            self.assertEqual([m.text() for m in consumer], ["abc"] * 3)


class Sending(Limited):
    def setUp(self):
        super().setUp()
        self.producer = Producer("sending", capacity=4)
        self.consumer = Consumer("sending")
        self.addCleanup(self.producer.close)
        self.addCleanup(self.consumer.close)
        drain(self.consumer)
        self.producer.send_batch(["x"] * 4)
        self.addCleanup(drain, self.consumer)

    def test_full(self):
        for call, least, most in (
            (lambda: self.producer.try_send(b"m"), 0, 0.05),
            (lambda: self.producer.send(b"m", timeout=0), 0, 0.05),
            (lambda: self.producer.send_batch([b"m"], timeout=0), 0, 0.05),
            (lambda: self.producer.send(b"m", timeout=0.25), 0.25, 1),
            (lambda: self.producer.send_json(1, timeout=0.25), 0.25, 1),
            (lambda: self.producer.send_batch([b"m"], timeout=0.25), 0.25, 1),
            (lambda: self.producer.send(b"m"), 5, 7),
        ):
            start = time.monotonic()
            with self.assertRaises(ChannelFull) as raised:
                call()
            took = time.monotonic() - start
            self.assertEqual(raised.exception.code, dmxp.ERROR_CHANNEL_FULL)
            self.assertTrue(least <= took < most, took)
        for _ in range(4):
            self.assertEqual(self.consumer.receive(0).data, b"x")
        self.assertIsNone(self.consumer.receive(0), "a send that failed sent something")

    def test_waits_for_room(self):
        for call in (lambda: self.producer.send("y"), lambda: self.producer.send("y", None),
                     lambda: self.producer.send_batch(["y"]),
                     lambda: self.producer.send_batch(["y"], timeout=None)):
            sender = self.start(call)
            time.sleep(0.25)
            self.assertTrue(sender.is_alive())
            self.consumer.receive(0)
            self.assertIsNone(sender.result())

    def test_a_batch_larger_than_the_channel_fails_at_once(self):
        start = time.monotonic()
        with self.assertRaises(DMXPError) as raised:
            self.producer.send_batch(["x"] * 5, timeout=None)
        self.assertEqual(raised.exception.code, dmxp.ERROR_INVALID_ARG)
        self.assertLess(time.monotonic() - start, 1)

    def test_close_ends_the_wait(self):
        sender = self.start(self.producer.send, "y", None)
        time.sleep(0.3)
        start = time.monotonic()
        self.producer.close()
        self.assertIn("closed", str(sender.result()))
        self.assertLess(time.monotonic() - start, 1)


class Errors(Case):
    channel = "errors"

    def test_each_code_has_its_class(self):
        for name, code in (("ChannelFull", -4), ("MessageTooLarge", -8), ("Corrupt", -9),
                           ("Disconnected", -10), ("IncompatibleVersion", -11),
                           ("OutOfMemory", -12), ("NotFound", -13), ("Busy", -14)):
            kind = getattr(dmxp, name)
            self.assertTrue(issubclass(kind, DMXPError))
            self.assertIs(type(dmxp._ffi.error(code, "text")), kind)
        self.assertIs(type(dmxp._ffi.error(-6, "text")), DMXPError)

    def test_survive_pickling(self):
        # As when a multiprocessing pool hands them to the parent.
        error = pickle.loads(pickle.dumps(ChannelFull("full", -4)))
        self.assertEqual((type(error), error.code, str(error)), (ChannelFull, -4, "full (error -4)"))

    def test_too_large(self):
        with self.assertRaises(dmxp.MessageTooLarge) as raised:
            self.producer.send(bytes(200 * 1024 * 1024))
        self.assertEqual(raised.exception.code, dmxp.ERROR_MESSAGE_TOO_LARGE)

    def test_opening_has_a_reason_and_a_code(self):
        for kind in (Producer, Consumer):
            with self.assertRaisesRegex(DMXPError, "power of two") as raised:
                kind("errors-capacity", capacity=3)
            self.assertEqual(raised.exception.code, dmxp.ERROR_INVALID_ARG)

    def test_a_missing_region_is_named(self):
        for call in (lambda: dmxp.grow_channel("a", 8, region="dmxp-tests-missing"),
                     lambda: dmxp.remove_channel(1, region="dmxp-tests-missing")):
            with self.assertRaisesRegex(dmxp.NotFound, "dmxp-tests-missing"):
                call()

    def test_arguments(self):
        for bad in (0, -1, 2**32):
            with self.assertRaises(ValueError):
                Producer(self.channel, capacity=bad)
            with self.assertRaises(ValueError):
                Consumer(self.channel, capacity=bad)
        with self.assertRaises(TypeError):
            self.producer.send(5)


class Closing(Case):
    channel = "closing"

    def test_use_after_close(self):
        with self.producer:
            pass
        self.producer.close()
        self.consumer.close()
        self.assertTrue(self.producer.closed and self.consumer.closed)
        for call in (lambda: self.producer.send(b"x"), lambda: self.producer.send_batch([b"x"]),
                     lambda: self.producer.try_send(b"x"), lambda: self.consumer.receive(0),
                     self.consumer.try_receive, self.consumer.peek, self.producer.__enter__):
            with self.assertRaisesRegex(DMXPError, "closed"):
                call()
        self.assertEqual(list(self.consumer), [])

    def test_freed_once_and_after_an_error(self):
        with self.assertRaises(KeyError):
            with Producer(self.channel) as producer:
                raise KeyError
        self.assertTrue(producer.closed)
        with self.assertRaises(TypeError):
            self.producer.send_batch([1])
        freed = []
        real = self.consumer._lib

        class Counting:
            def __getattr__(self, name):
                function = getattr(real, name)
                if not name.endswith("_free"):
                    return function
                return lambda ptr: (freed.append(ptr), function(ptr))

        self.consumer._lib = Counting()
        self.consumer.close()
        self.consumer.close()
        self.consumer.__del__()
        self.assertEqual(len(freed), 1)

    def test_close_from_another_thread(self):
        for timeout in (60, None):
            for read in ("receive", "peek"):
                consumer = Consumer(self.channel)
                waiting = [self.start(getattr(consumer, read), timeout) for _ in range(3)]
                time.sleep(0.25)
                start = time.monotonic()
                consumer.close()
                for thread in waiting:
                    self.assertIn("closed", str(thread.result()))
                self.assertLess(time.monotonic() - start, 1)
                self.assertIsNone(consumer._ptr, "not freed")

    def test_close_while_the_main_thread_waits(self):
        timer = threading.Timer(0.3, self.consumer.close)
        timer.start()
        with self.assertRaisesRegex(DMXPError, "closed"):
            self.consumer.receive()
        timer.join(5)
        self.assertIsNone(self.consumer._ptr)

    def test_close_ends_a_loop(self):
        loop = self.start(lambda: [m.data for m in self.consumer])
        self.producer.send(b"one")
        time.sleep(0.3)
        self.consumer.close()
        self.assertEqual(loop.result(), [b"one"])

    def test_close_during_traffic(self):
        def use(call):
            while True:
                try:
                    call()
                except ChannelFull:
                    pass
                except DMXPError as e:
                    return str(e)

        for _ in range(30):
            producer, consumer = Producer(self.channel), Consumer(self.channel)
            threads = [self.start(use, lambda: producer.send(b"x" * 2000, 0.01)) for _ in range(2)]
            threads += [self.start(use, lambda: consumer.receive(0.01)) for _ in range(2)]
            time.sleep(0.005)
            producer.close()
            consumer.close()
            for thread in threads:
                self.assertIn("closed", thread.result())


class Threads(Case):
    channel = "threads"

    def test_shared_handles(self):
        count, got, errors = 200, [], []
        stop = threading.Event()

        def send(k):
            try:
                for i in range(count):
                    data = f"{k}:{i}:".encode().ljust(6000 if i % 7 == 0 else 20, b".")
                    self.producer.send(data)
            except BaseException as e:
                errors.append(e)

        def receive():
            try:
                while not stop.is_set():
                    message = self.consumer.receive(0.05)
                    if message:
                        got.append(message.data)
            except BaseException as e:
                errors.append(e)

        senders = [threading.Thread(target=send, args=(k,), daemon=True) for k in range(4)]
        receivers = [threading.Thread(target=receive, daemon=True) for _ in range(4)]
        for thread in senders + receivers:
            thread.start()
        for thread in senders:
            thread.join(20)
        deadline = time.monotonic() + 5
        while len(got) < 4 * count and time.monotonic() < deadline:
            time.sleep(0.01)
        stop.set()
        for thread in receivers:
            thread.join(5)
        self.assertEqual(errors, [])
        self.assertEqual((len(got), len(set(got))), (4 * count, 4 * count))


def remove_region(name):
    """Delete a region that nothing has open."""
    digest = hashlib.sha256(name.encode()).hexdigest()[:10]
    mac = sys.platform == "darwin"
    for shm in (f"/{'dmxp_' if mac else ''}dmxp_r_{digest}", f"/dmxp{digest}_ctrl"):
        try:
            _posixshmem.shm_unlink(shm)
        except FileNotFoundError:
            pass
    if mac:
        home = Path(pwd.getpwuid(os.geteuid()).pw_dir)
        locks = home / "Library/Application Support/dmxp" / f"dmxp_r_{digest}"
    else:
        locks = Path(f"/dev/shm/dmxp_r_{digest}.locks")
    shutil.rmtree(locks, ignore_errors=True)


class Channels(Limited):
    """Looking after channels, in a region of our own, because a channel never shrinks."""

    def setUp(self):
        super().setUp()
        self.region = f"dmxp-grow-{os.getpid()}"
        remove_region(self.region)
        self.addCleanup(remove_region, self.region)
        self.producer = Producer("a", region=self.region, capacity=4)
        self.consumer = Consumer("a", region=self.region)
        self.addCleanup(self.producer.close)
        self.addCleanup(self.consumer.close)

    def grow(self, channel, capacity):
        return dmxp.grow_channel(channel, capacity, region=self.region)

    def assert_refused(self, code, channel, capacity):
        with self.assertRaises(DMXPError) as raised:
            self.grow(channel, capacity)
        self.assertEqual(raised.exception.code, code)

    def send(self, numbers):
        for number in numbers:
            self.producer.try_send(bytes([number]))

    def assert_receives(self, numbers):
        for number in numbers:
            self.assertEqual(self.consumer.receive(1).data, bytes([number]))

    def test_the_region_is_separate(self):
        with Consumer("a") as elsewhere:
            drain(elsewhere)
            self.send([1])
            self.assertIsNone(elsewhere.receive(0.1))
        self.assert_receives([1])

    def test_unread_messages_stay_and_more_fit(self):
        self.send(range(4))
        with self.assertRaises(ChannelFull):
            self.producer.try_send(b"full")
        self.assertEqual(self.grow("a", 16), 16)
        self.send(range(4, 16))
        self.assert_receives(range(16))
        self.assertIsNone(self.consumer.try_receive())

    def test_opening_with_a_capacity_grows(self):
        self.send(range(4))
        with Consumer("a", region=self.region, capacity=8):
            self.send(range(4, 8))
        # A smaller one, or none, changes nothing.
        with Producer("a", region=self.region, capacity=2), Producer("a", region=self.region):
            pass
        self.assertEqual(self.grow("a", 2), 8)
        with self.assertRaises(dmxp.Busy):
            Producer("a", region=self.region, capacity=16)
        self.assert_receives(range(8))

    def test_large_enough_already(self):
        self.assertEqual(self.grow("a", 4), 4)
        self.assertEqual(self.grow("a", 2), 4)
        self.send(range(4))
        with self.assertRaises(ChannelFull):
            self.producer.try_send(b"full")

    def test_refused(self):
        for capacity in (1, 3):
            self.assert_refused(dmxp.ERROR_INVALID_ARG, "a", capacity)
        for channel in ("b", 2):
            self.assert_refused(dmxp.ERROR_NOT_FOUND, channel, 8)
            self.assert_refused(dmxp.ERROR_NOT_FOUND, channel, 8)
        self.assert_refused(dmxp.ERROR_OUT_OF_MEMORY, "a", 2**30)
        for channel, capacity in ((-1, 8), ("a", 0), ("a", 2**32)):
            with self.assertRaises(ValueError):
                self.grow(channel, capacity)

    def test_old_messages_are_received_before_the_next_growth(self):
        self.send(range(3))
        self.assertEqual(self.grow("a", 8), 8)
        self.assert_refused(dmxp.ERROR_BUSY, "a", 16)
        self.assert_receives(range(3))
        self.assertEqual(self.grow("a", 16), 16)

    def test_remove(self):
        self.send([1])
        with self.assertRaises(dmxp.Busy):
            dmxp.remove_channel("a", region=self.region)
        self.producer.close()
        self.consumer.close()
        self.assertIsNone(dmxp.remove_channel("a", region=self.region))
        for channel in ("a", 255):
            with self.assertRaises(dmxp.NotFound):
                dmxp.remove_channel(channel, region=self.region)
        with Consumer("a", region=self.region) as new:
            self.assertIsNone(new.try_receive(), "the old message is back")


CHILD = """
import sys, dmxp
with dmxp.Consumer(sys.argv[1]) as requests, dmxp.Producer(sys.argv[2]) as replies:
    print("ready", flush=True)
    for _ in range(3):
        replies.send(requests.receive(10).data.upper())
"""

# Waits in the call that the arguments name, without a limit.
WAIT = """
import sys, dmxp
kind, channel, call = sys.argv[1:]
with getattr(dmxp, kind)(channel) as handle:
    print("ready", flush=True)
    try:
        if call == "loop":
            for message in handle: pass
        elif kind == "Producer":
            handle.send("x", timeout=None)
        else:
            getattr(handle, call)(None)
    except KeyboardInterrupt:
        print("stopped")
"""


# Uses the store for large messages in both directions, as that has threads too.
THREADS = """
import os, signal, sys, dmxp
with dmxp.Consumer(sys.argv[1]) as consumer, dmxp.Producer(sys.argv[1]) as producer:
    producer.send(b"x" * 100_000)
    consumer.receive()
    print("ready", flush=True)
    for thread in os.listdir("/proc/self/task"):
        with open(f"/proc/self/task/{thread}/status") as file:
            status = dict(line.split(":", 1) for line in file)
        if not int(status["SigBlk"], 16) >> signal.SIGINT - 1 & 1:
            print(status["Name"].strip(), int(thread) == os.getpid())
"""


class Processes(Case):
    channel = "processes"

    def spawn(self, code, *args):
        child = subprocess.Popen([sys.executable, "-c", code, *args], stdout=subprocess.PIPE,
                                 text=True)
        self.addCleanup(child.stdout.close)
        self.addCleanup(child.wait)
        self.addCleanup(child.kill)
        self.assertEqual(child.stdout.readline(), "ready\n")
        return child

    def assert_stopped(self, child):
        self.assertEqual(child.communicate(timeout=5)[0], "stopped\n")
        self.assertEqual(child.returncode, 0)

    def test_ctrl_c_ends_a_wait_without_timeout(self):
        with Producer("processes-full", capacity=2) as producer:
            try:
                producer.send_batch(["x"] * 2, timeout=0)
            except ChannelFull:
                pass
            for args in (("Consumer", self.channel, "receive"), ("Consumer", self.channel, "peek"),
                         ("Consumer", self.channel, "loop"), ("Producer", "processes-full", "send")):
                child = self.spawn(WAIT, *args)
                time.sleep(0.3)
                start = time.monotonic()
                child.send_signal(signal.SIGINT)
                self.assert_stopped(child)
                self.assertLess(time.monotonic() - start, 1)

    def test_ctrl_c_together_with_a_message_loses_nothing(self):
        for size in (10, 100_000):
            for _ in range(5):
                child = self.spawn(WAIT, "Consumer", self.channel, "receive")
                time.sleep(0.15)
                # While it is paused, both arrive, so it finds both at once.
                child.send_signal(signal.SIGSTOP)
                self.producer.send(b"k" * size)
                child.send_signal(signal.SIGINT)
                child.send_signal(signal.SIGCONT)
                self.assert_stopped(child)
                self.assertEqual(self.payload(1), b"k" * size)

    @unittest.skipUnless(sys.platform == "linux", "needs /proc")
    def test_only_the_main_thread_takes_ctrl_c(self):
        """Linux gives it to any thread that doesn't block it. If one of ours took it, a message
        that comes at the same time would be lost."""
        takers = self.spawn(THREADS, "processes-threads").communicate(timeout=5)[0].splitlines()
        self.assertEqual([taker.split()[-1] for taker in takers], ["True"], takers)

    def test_an_interrupted_receive_keeps_what_it_has_taken(self):
        real = self.consumer._lib

        class Interrupting:
            """Ctrl-C arrives when a call has just taken a message."""
            def __getattr__(self, name):
                function = getattr(real, name)
                if name != "dmxp_consumer_receive_ext":
                    return function

                def call(*args):
                    code = function(*args)
                    if code == dmxp.SUCCESS:
                        signal.raise_signal(signal.SIGINT)
                    return code
                return call

        for data in (b"first", b"f" * 50_000):
            self.producer.send(data)
            self.producer.send(b"second")
            self.consumer._lib = Interrupting()
            with self.assertRaises(KeyboardInterrupt):
                self.consumer.receive()
            self.consumer._lib = real
            self.assertEqual(self.consumer.peek().data, data)
            self.assertEqual([self.payload(0), self.payload(0)], [data, b"second"])
            self.assertIsNone(self.consumer.try_receive())

    def test_a_signal_handler_may_use_the_consumer(self):
        got = []
        old = signal.signal(signal.SIGUSR1, lambda *_: got.append(self.payload()))
        self.addCleanup(signal.signal, signal.SIGUSR1, old)

        def interrupt():
            time.sleep(0.2)
            os.kill(os.getpid(), signal.SIGUSR1)
            time.sleep(0.3)
            self.producer.send(b"for the handler")
            time.sleep(0.3)
            self.producer.send(b"for the caller")

        other = self.start(interrupt)
        self.assertEqual(self.payload(), b"for the caller")
        self.assertEqual(got, [b"for the handler"])
        other.result()

    def test_two_processes(self):
        with Consumer("processes-replies") as replies:
            drain(replies)
            child = self.spawn(CHILD, self.channel, "processes-replies")
            for data in (b"a", b"b" * 100_000, b"c"):
                self.producer.send(data)
                self.assertEqual(replies.receive(10).data, data.upper())
            self.assertEqual(child.wait(10), 0)


class Forking(Case):
    """The child of a fork uses the handles of its parent, and both keep working."""

    channel = "forking"

    def in_child(self, target, *args):
        """Run target in a forked child, and return what it returned or raised."""
        reader, writer = multiprocessing.get_context("fork").Pipe(duplex=False)

        def run():
            try:
                result = target(*args)
            except BaseException as e:
                result = e
            writer.send(result)

        child = multiprocessing.get_context("fork").Process(target=run)
        child.start()
        writer.close()
        self.addCleanup(reader.close)
        self.assertTrue(reader.poll(20), "the child hangs")
        result = reader.recv()
        child.join(10)
        self.assertEqual(child.exitcode, 0)
        if isinstance(result, BaseException):
            raise result
        return result

    def test_handles_reopen_in_the_child(self):
        self.producer.send(b"to child")

        def child():
            got = self.consumer.receive(5).data
            self.producer.send(b"from child")
            self.producer.send_batch([b"and", b"more"])
            return got

        self.assertEqual(self.in_child(child), b"to child")
        self.assertEqual([self.payload() for _ in range(3)], [b"from child", b"and", b"more"])
        self.producer.send(b"parent still works")
        self.assertEqual(self.payload(), b"parent still works")

    def test_settings_survive(self):
        region = f"dmxp-fork-{os.getpid()}"
        self.addCleanup(remove_region, region)
        with Consumer(3, region=region, disconnect_after=0.2) as consumer:
            os.environ["DMXP_REGION"], old = "dmxp-tests-wrong", os.environ["DMXP_REGION"]
            self.addCleanup(os.environ.__setitem__, "DMXP_REGION", old)

            def child():
                try:
                    consumer.receive()
                except Disconnected:
                    self.producer.send("right region")
                    return "disconnected"

            self.assertEqual(self.in_child(child), "disconnected")
            self.assertEqual(self.payload(), b"right region")

    def test_closing_in_the_child_closes_nothing_of_the_parent(self):
        unused = Producer(self.channel)
        self.addCleanup(unused.close)

        def child():
            unused.close()
            self.producer.send(b"x")
            self.producer.close()
            self.consumer.peek()
            self.consumer.close()
            try:
                unused.send(b"x")
            except DMXPError as e:
                return str(e)

        self.assertIn("closed", self.in_child(child))
        self.assertEqual(self.payload(), b"x")
        # The shared table still says that we have a producer and a consumer.
        with Consumer(self.channel, disconnect_after=0) as other:
            self.assertFalse(other._lib.dmxp_consumer_disconnected(other._ptr))
        with self.assertRaises(dmxp.Busy):
            dmxp.remove_channel(self.channel)
        self.consumer.close()
        with self.assertRaises(dmxp.Busy):
            dmxp.remove_channel(self.channel)

    def test_a_closed_handle_stays_closed(self):
        self.producer.close()
        with self.assertRaisesRegex(DMXPError, "closed"):
            self.in_child(self.producer.send, b"x")

    def test_while_threads_use_the_handles(self):
        stop = threading.Event()
        count = [0, 0]

        def send():
            while not stop.is_set():
                self.producer.send(b"t" * (5000 if count[0] % 5 == 0 else 50))
                count[0] += 1

        def receive():
            while True:
                message = self.consumer.receive(0.3)
                if message is not None:
                    count[1] += message.data != b"from child"
                elif stop.is_set():
                    return

        threads = [self.start(send), self.start(receive), self.start(receive)]
        sent = Consumer("forking-other")
        self.addCleanup(sent.close)
        drain(sent)
        with Producer("forking-other") as other:
            for _ in range(10):
                def child():
                    self.producer.send(b"from child")
                    other.send(b"ok")
                    return True
                self.assertTrue(self.in_child(child))
                self.assertEqual(sent.receive(5).data, b"ok")
        stop.set()
        for thread in threads:
            self.assertIsNone(thread.result())
        self.assertEqual(count[0], count[1], "the parent's messages")

    def test_a_message_held_by_the_parent_is_not_delivered_twice(self):
        # Interrupted after taking it: the parent's handle keeps the message.
        self.producer.send(b"held")
        self.consumer._undelivered.append(self.consumer.receive(1))
        self.assertIsNone(self.in_child(lambda: self.consumer.try_receive()))
        self.assertEqual(self.payload(), b"held")

    def test_threads_of_the_child_share_one_new_handle(self):
        def child():
            threads = [self.start(self.producer.send, b"x") for _ in range(8)]
            results = [thread.result() for thread in threads]
            return results, self.producer._active

        self.assertEqual(self.in_child(child), ([None] * 8, 0))
        for _ in range(8):
            self.payload()
        self.assertIsNone(self.consumer.try_receive())

    def test_fork_of_a_fork(self):
        def grandchild():
            self.producer.send(b"grandchild")
            return True

        def child():
            self.producer.send(b"child")
            return self.in_child(grandchild)

        self.assertTrue(self.in_child(child))
        self.assertEqual([self.payload(), self.payload()], [b"child", b"grandchild"])


if __name__ == "__main__":
    unittest.main()
