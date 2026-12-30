"""Tests of the dmxp package. They use the region DMXP_REGION (default "dmxp-tests").

    python3 -m unittest discover -s python/tests      # with dmxp installed

Prefix PYTHONPATH=python/src to test the checkout instead.
"""

import faulthandler
import hashlib
import os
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

os.environ.setdefault("DMXP_REGION", "dmxp-tests")

import dmxp
from dmxp import Consumer, DMXPError, Producer

LIMIT = 30  # seconds; a test that takes longer ends the whole run with a traceback


class Case(unittest.TestCase):
    channel = 1

    def setUp(self):
        faulthandler.dump_traceback_later(LIMIT, exit=True)
        self.addCleanup(faulthandler.cancel_dump_traceback_later)
        self.producer = Producer(self.channel)
        self.consumer = Consumer(self.channel)
        self.addCleanup(self.producer.close)
        self.addCleanup(self.consumer.close)
        while self.consumer.receive(0) is not None:  # left over from an earlier run
            pass

    def payload(self, timeout=5):
        received = self.consumer.receive(timeout)
        self.assertIsNotNone(received)
        return received[0]


class Messages(Case):
    def test_small(self):
        for data, expected in [(b"a\0b", b"a\0b"), ("é", "é".encode()), (b"", b""),
                               (bytearray(b"xy"), b"xy"), (memoryview(b"mv"), b"mv")]:
            self.producer.send(data)
            self.assertEqual(self.payload(), expected)

    def test_metadata(self):
        self.producer.send(b"abc")
        _, meta = self.consumer.receive(1)
        self.assertEqual((meta.channel_id, meta.payload_len, meta.sender_pid),
                         (self.channel, 3, os.getpid()))

    def test_large(self):
        for size in (4096, 4097, 1_000_000, 8_000_000, 100):
            data = os.urandom(size)
            self.producer.send(data)
            self.assertEqual(self.consumer.peek()[0], data)
            self.assertEqual(self.payload(), data)

    def test_batch(self):
        messages = [b"one", b"", b"x" * 100_000, "four"]
        self.producer.send_batch(iter(messages))
        self.producer.send_batch([])
        self.assertEqual([self.payload() for _ in messages],
                         [b"one", b"", b"x" * 100_000, b"four"])
        self.assertIsNone(self.consumer.receive(0))

    def test_peek_leaves_the_message(self):
        self.assertIsNone(self.consumer.peek())
        self.producer.send(b"p")
        self.assertEqual(self.consumer.peek(1)[0], b"p")
        self.assertEqual(self.payload(), b"p")

    def test_channels(self):
        self.assertIn(self.channel, dmxp.list_channels())
        self.assertGreaterEqual(dmxp.channel_count(), 1)


class Timeouts(Case):
    channel = 2

    def test_seconds(self):
        for read in (self.consumer.receive, self.consumer.peek):
            start = time.monotonic()
            self.assertIsNone(read(0.35))
            self.assertTrue(0.34 <= time.monotonic() - start < 3)

    def test_zero_does_not_wait(self):
        start = time.monotonic()
        self.assertIsNone(self.consumer.receive(0))
        self.assertLess(time.monotonic() - start, 0.1)

    def test_message_ends_the_wait(self):
        timer = threading.Timer(0.3, self.producer.send, [b"late"])
        timer.start()
        self.addCleanup(timer.join, 5)
        self.assertEqual(self.payload(10), b"late")

    def test_bad_timeouts(self):
        for timeout in (-1, float("nan")):
            with self.assertRaises(ValueError):
                self.consumer.receive(timeout)

    def test_disconnected(self):
        self.producer.send(b"last")
        self.producer.close()
        self.assertEqual(self.payload(None), b"last")
        start = time.monotonic()
        with self.assertRaises(DMXPError) as raised:
            self.consumer.receive()
        self.assertEqual(raised.exception.code, dmxp.ERROR_DISCONNECTED)
        self.assertTrue(4.9 <= time.monotonic() - start < 8)

    def test_a_restarting_producer_is_waited_for(self):
        self.producer.close()
        back = []

        def restart():
            back.append(Producer(self.channel))
            back[0].send(b"back")

        timer = threading.Timer(1, restart)
        timer.start()
        self.assertEqual(self.payload(None), b"back")
        timer.join(5)
        back[0].close()


class Errors(Case):
    channel = 3

    def test_channel_full(self):
        with Producer(4, capacity=4) as producer, Consumer(4) as consumer:
            while consumer.receive(0) is not None:
                pass
            with self.assertRaises(DMXPError) as raised:
                for _ in range(10):
                    producer.send(b"m")
            self.assertEqual(raised.exception.code, dmxp.ERROR_CHANNEL_FULL)
            while consumer.receive(0) is not None:
                pass

    def test_too_large(self):
        with self.assertRaises(DMXPError) as raised:
            self.producer.send(bytes(200 * 1024 * 1024))
        self.assertEqual(raised.exception.code, dmxp.ERROR_MESSAGE_TOO_LARGE)

    def test_carries_the_library_message(self):
        with self.assertRaisesRegex(DMXPError, "failed to build consumer: .+"):
            Consumer(200)
        with self.assertRaisesRegex(DMXPError, "failed to build producer: .+"):
            Producer(5, capacity=3)

    def test_opening_has_a_code(self):
        with self.assertRaisesRegex(DMXPError, "no channel 200") as raised:
            Consumer(200)
        self.assertEqual(raised.exception.code, dmxp.ERROR_NOT_FOUND)
        with self.assertRaises(DMXPError) as raised:
            Producer(5, capacity=3)
        self.assertEqual(raised.exception.code, dmxp.ERROR_INVALID_ARG)

    def test_a_missing_region_is_named(self):
        # A new process, because the region is chosen when the first handle opens.
        code = ("import dmxp\n"
                "for call in (lambda: dmxp.Consumer(1), dmxp.channel_count, dmxp.list_channels):\n"
                "    try: call()\n"
                "    except dmxp.DMXPError as e: print(e.code, e)\n")
        env = {**os.environ, "DMXP_REGION": "dmxp-tests-missing"}
        out = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True,
                             text=True, timeout=20).stdout.splitlines()
        self.assertEqual(len(out), 3, out)
        for line in out:
            self.assertRegex(line, r"^-13 .*dmxp-tests-missing.*producer")

    def test_arguments(self):
        for bad in (-1, 2**32 + 1):
            with self.assertRaises(ValueError):
                Producer(bad)
            with self.assertRaises(ValueError):
                Consumer(bad)
        with self.assertRaises(TypeError):
            self.producer.send(5)


class Closing(Case):
    channel = 6

    def test_use_after_close(self):
        with self.producer:
            pass
        self.producer.close()
        self.consumer.close()
        self.assertTrue(self.producer.closed and self.consumer.closed)
        for call in (lambda: self.producer.send(b"x"), lambda: self.producer.send_batch([b"x"]),
                     lambda: self.consumer.receive(0), self.consumer.peek,
                     self.producer.__enter__):
            with self.assertRaisesRegex(DMXPError, "closed"):
                call()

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
            consumer, outcome = Consumer(self.channel), []

            def wait():
                try:
                    outcome.append(consumer.receive(timeout))
                except DMXPError as e:
                    outcome.append(e)

            thread = threading.Thread(target=wait, daemon=True)
            thread.start()
            time.sleep(0.3)
            consumer.close()
            thread.join(5)
            self.assertFalse(thread.is_alive())
            self.assertIsNone(consumer._ptr)
            self.assertIn("closed", str(outcome[0]))


class Threads(Case):
    channel = 7

    def test_shared_handles(self):
        count, got, errors = 200, [], []
        stop = threading.Event()

        def send(k):
            try:
                for i in range(count):
                    data = f"{k}:{i}:".encode().ljust(6000 if i % 7 == 0 else 20, b".")
                    while True:
                        try:
                            self.producer.send(data)
                            break
                        except DMXPError as e:
                            if e.code != dmxp.ERROR_CHANNEL_FULL:
                                raise
                            time.sleep(0.001)
            except BaseException as e:
                errors.append(e)

        def receive():
            try:
                while not stop.is_set():
                    received = self.consumer.receive(0.05)
                    if received:
                        got.append(received[0])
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
    """Delete a region that nothing has open. There is no call for this in Python."""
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


class Growing(unittest.TestCase):
    def setUp(self):
        faulthandler.dump_traceback_later(LIMIT, exit=True)
        self.addCleanup(faulthandler.cancel_dump_traceback_later)
        # A channel never shrinks, so each test needs a region that is new.
        name = f"dmxp-grow-{os.getpid()}"
        old = os.environ["DMXP_REGION"]
        remove_region(name)
        os.environ["DMXP_REGION"] = name
        self.addCleanup(os.environ.__setitem__, "DMXP_REGION", old)
        self.addCleanup(remove_region, name)
        self.producer = Producer(1, capacity=4)
        self.consumer = Consumer(1)
        self.addCleanup(self.producer.close)
        self.addCleanup(self.consumer.close)

    def assert_refused(self, code, channel, capacity):
        with self.assertRaises(DMXPError) as raised:
            dmxp.grow_channel(channel, capacity)
        self.assertEqual(raised.exception.code, code)

    def send(self, numbers):
        for number in numbers:
            self.producer.send(bytes([number]))

    def assert_receives(self, numbers):
        for number in numbers:
            self.assertEqual(self.consumer.receive(1)[0], bytes([number]))

    def test_unread_messages_stay_and_more_fit(self):
        self.send(range(4))
        with self.assertRaises(DMXPError):
            self.producer.send(b"full")
        self.assertEqual(dmxp.grow_channel(1, 16), 16)
        self.send(range(4, 16))
        self.assert_receives(range(16))
        self.assertIsNone(self.consumer.receive(0))

    def test_large_enough_already(self):
        self.assertEqual(dmxp.grow_channel(1, 4), 4)
        self.assertEqual(dmxp.grow_channel(1, 2), 4)
        self.send(range(4))
        with self.assertRaises(DMXPError):
            self.producer.send(b"full")

    def test_refused(self):
        for capacity in (0, 1, 3):
            self.assert_refused(dmxp.ERROR_INVALID_ARG, 1, capacity)
        self.assert_refused(dmxp.ERROR_NOT_FOUND, 2, 8)
        self.assertNotIn(2, dmxp.list_channels())
        self.assert_refused(dmxp.ERROR_OUT_OF_MEMORY, 1, 2**30)
        for channel, capacity in ((-1, 8), (1, 2**32)):
            with self.assertRaises(ValueError):
                dmxp.grow_channel(channel, capacity)

    def test_old_messages_are_received_before_the_next_growth(self):
        self.send(range(3))
        self.assertEqual(dmxp.grow_channel(1, 8), 8)
        self.assert_refused(dmxp.ERROR_BUSY, 1, 16)
        self.assert_receives(range(3))
        self.assertEqual(dmxp.grow_channel(1, 16), 16)


CHILD = """
import sys, dmxp
with dmxp.Consumer(int(sys.argv[1])) as requests, dmxp.Producer(int(sys.argv[2])) as replies:
    print("ready", flush=True)
    for _ in range(3):
        replies.send(requests.receive(10)[0].upper())
"""


WAIT_FOREVER = """
import sys, dmxp
with dmxp.Consumer(int(sys.argv[1])) as consumer:
    print("ready", flush=True)
    try:
        getattr(consumer, sys.argv[2])(None)
    except KeyboardInterrupt:
        print("stopped")
"""


class Processes(Case):
    channel = 8

    def test_ctrl_c_ends_a_wait_without_timeout(self):
        for call in ("receive", "peek"):
            child = subprocess.Popen(
                [sys.executable, "-c", WAIT_FOREVER, str(self.channel), call],
                stdout=subprocess.PIPE, text=True,
            )
            self.addCleanup(child.stdout.close)
            self.addCleanup(child.kill)
            self.assertEqual(child.stdout.readline(), "ready\n")
            time.sleep(0.3)
            child.send_signal(signal.SIGINT)
            self.assertEqual(child.communicate(timeout=5)[0], "stopped\n")
            self.assertEqual(child.returncode, 0)

    def test_two_processes(self):
        with Producer(9) as replies_keepalive, Consumer(9) as replies:
            while replies.receive(0) is not None:
                pass
            child = subprocess.Popen(
                [sys.executable, "-c", CHILD, str(self.channel), "9"],
                stdout=subprocess.PIPE, text=True,
            )
            self.addCleanup(child.stdout.close)
            self.addCleanup(child.kill)
            self.assertEqual(child.stdout.readline(), "ready\n")
            for data in (b"a", b"b" * 100_000, b"c"):
                self.producer.send(data)
                self.assertEqual(replies.receive(10)[0], data.upper())
            self.assertEqual(child.wait(10), 0)

    def test_fork(self):
        read, write = os.pipe()
        pid = os.fork()
        if pid == 0:
            try:
                try:
                    self.producer.send(b"x")
                    result = "sent"
                except DMXPError as e:
                    result = str(e)
                self.producer.close()
                with Producer(self.channel) as fresh:
                    fresh.send(b"from child")
                os.write(write, result.encode())
            finally:
                os._exit(0)
        os.close(write)
        self.addCleanup(os.close, read)
        os.waitpid(pid, 0)
        self.assertIn("fork", os.read(read, 500).decode())
        self.assertEqual(self.payload(), b"from child")


if __name__ == "__main__":
    unittest.main()
