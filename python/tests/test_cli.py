"""Tests of the `dmxp` command. Each test uses a region of its own.

    python3 -m unittest discover -s python/tests      # with dmxp installed
"""

import hashlib
import json
import os
import pty
import pwd
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from dmxp import _doctor, _ffi, _status, cli
from dmxp._doctor import MB, NOTE, OK, PROBLEM, Machine

LIMIT = 30  # seconds for any command

# A program that opens channels ("send:jobs", "receive:jobs"), sends ("put:jobs:3"), says that it is
# ready, goes on until its input closes, and then closes everything. It uses the C interface only.
PROGRAM = """
import ctypes, sys
from dmxp import _ffi
lib = _ffi.library()
options = _ffi.Options(ctypes.sizeof(_ffi.Options), sys.argv[1].encode(), 0, 0)
opened, closing = {}, []
for word in sys.argv[2:]:
    what, channel, *number = word.split(":")
    if what == "put":
        for _ in range(int(number[0])):
            assert lib.dmxp_producer_send_timeout(opened[channel], b"SECRET", 6, 0) == 0
        continue
    function = lib.dmxp_producer_open if what == "send" else lib.dmxp_consumer_open
    options.capacity = int(number[0]) if number else 0
    handle = function(channel.encode(), options)
    assert handle, _ffi.last_error()
    opened.setdefault(channel, handle)
    closing.append((lib.dmxp_producer_free if what == "send" else lib.dmxp_consumer_free, handle))
print("ready", flush=True)
sys.stdin.read()
for free, handle in closing:
    free(handle)
"""


def environment(**changes):
    env = {**os.environ, "PYTHONPATH": str(Path(cli.__file__).parents[1]), "COLUMNS": "80"}
    env.pop("DMXP_REGION", None)
    env.pop("DMXP_REGION_SIZE", None)
    return {**env, **changes}


class Case(unittest.TestCase):
    """Runs the command on a region that is gone afterwards."""

    def setUp(self):
        self.region = f"cli-{os.getpid()}-{self._testMethodName[5:]}"[:28]
        self.addCleanup(self.clean_up, self.region)

    @staticmethod
    def clean_up(region):
        _status.reset_region(region, force=True)
        name = "dmxp_r_" + hashlib.sha256(region.encode()).hexdigest()[:10]
        if sys.platform == "darwin":
            home = Path(pwd.getpwuid(os.geteuid()).pw_dir)
            shutil.rmtree(home / "Library/Application Support/dmxp" / name)
        else:
            shutil.rmtree(f"/dev/shm/{name}.locks")

    def program(self, *words):
        """Start a program that uses channels, and wait until it does."""
        process = subprocess.Popen(
            [sys.executable, "-c", PROGRAM, self.region, *words],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, env=environment(),
        )
        self.addCleanup(process.stdout.close)
        self.addCleanup(process.stdin.close)
        self.addCleanup(process.wait)
        self.addCleanup(process.kill)
        self.assertEqual(process.stdout.readline(), b"ready\n")
        return process

    def left_behind(self, *words):
        """What a program leaves that has ended normally."""
        self.program(*words).communicate(timeout=LIMIT)

    def dmxp(self, *args, code=0, input=b"", region=True, **env):
        """Run the command, check its exit code, and return its output and its errors."""
        command = [sys.executable, "-m", "dmxp", *args]
        if region:
            command += ["--region", self.region]
        done = subprocess.run(
            command, input=input, capture_output=True, timeout=LIMIT, env=environment(**env)
        )
        out, err = done.stdout.decode(), done.stderr.decode()
        self.assertEqual(done.returncode, code, f"{args}\n{out}\n{err}")
        self.assertNotIn("Traceback", err)
        if args[0] != "peek" and "--json" not in args:
            for line in (out + err).splitlines():
                self.assertLessEqual(cli._columns(line), 80, line)
        return out, err

    def waiting(self, name):
        channels = _status.read_status(self.region)["channels"]
        return {channel["name"]: channel["waiting"] for channel in channels}[name]


def words(text):
    """The text without line breaks."""
    return " ".join(text.split())


class Status(Case):
    def test_no_region(self):
        out, err = self.dmxp("status", code=1)
        self.assertEqual(out, "")
        self.assertIn("doesn't exist", words(err))
        self.assertIn(f"`dmxp send test hello --region {self.region}`", words(err))
        self.dmxp("status", "--json", code=1)

    def test_no_channels(self):
        self.left_behind()
        self.left_behind("send:jobs")
        lib = _ffi.library()
        self.assertEqual(lib.dmxp_channel_remove(self.region.encode(), b"jobs"), 0)
        self.assertIn("No channels yet", self.dmxp("status")[0])

    def test_table(self):
        sender = self.program("send:jobs:16", "put:jobs:3", "send:7")
        receiver = self.program("receive:jobs")
        out, _ = self.dmxp("status")
        self.assertIn(f'Region "{self.region}"', out)
        self.assertIn("2 processes", words(out))
        rows = [line.split() for line in out.splitlines()[-3:]]
        self.assertEqual(rows[0], "CHANNEL NUMBER WAITING CAPACITY SENT SENDERS RECEIVERS".split())
        self.assertEqual(rows[1], ["-", "7", "0", "1024", "0", "1:", str(sender.pid), "none"])
        self.assertEqual(
            rows[2],
            ["jobs", "255", "3", "16", "3", "1:", str(sender.pid), "1:", str(receiver.pid)],
        )

    def test_region_from_the_environment(self):
        self.left_behind("send:jobs")
        out, _ = self.dmxp("status", region=False, DMXP_REGION=self.region)
        self.assertIn("jobs", out)

    def test_json(self):
        self.left_behind("send:jobs", "put:jobs:2")
        out, _ = self.dmxp("status", "--json")
        status = json.loads(out)
        self.assertEqual(status["region"], self.region)
        self.assertEqual(status["channels"][0]["waiting"], 2)
        self.assertEqual(status["processes"], [])

    def test_names_of_any_length_fit(self):
        self.left_behind("send:" + "日" * 21, "send:" + "x" * 64, "send:a\u202eb")
        out, _ = self.dmxp("status")  # checks the width
        self.assertIn("日日...", out)
        self.assertIn("a\\u202eb", out)
        # Where the terminal can't show them, the command still works.
        self.dmxp("status", PYTHONIOENCODING="ascii")

    def test_a_reader_that_stops_early(self):
        self.left_behind("send:jobs")
        command = f"{sys.executable} -m dmxp status --region {self.region} | true"
        done = subprocess.run(["sh", "-c", command], capture_output=True, env=environment())
        self.assertEqual(done.stderr, b"")


class SendAndPeek(Case):
    def test_send_then_peek(self):
        out, _ = self.dmxp("send", "jobs", "hi é")
        self.assertIn('Sent 5 bytes to channel "jobs". The channel is new.', words(out))
        self.assertIn("No program receives from it now", words(out))
        for _ in range(2):
            self.assertEqual(self.dmxp("peek", "jobs")[0], "hi é")
        self.assertEqual(self.waiting("jobs"), 1)
        self.program("receive:jobs")
        self.assertEqual(
            self.dmxp("send", "jobs", "more")[0], 'Sent 4 bytes to channel "jobs".\n'
        )

    def test_standard_input_is_sent_as_it_is(self):
        data = b"\xff\0\n" * 2000
        self.dmxp("send", "7", "-", input=data)
        command = [sys.executable, "-m", "dmxp", "peek", "7", "--region", self.region]
        done = subprocess.run(command, capture_output=True, timeout=LIMIT, env=environment())
        self.assertEqual(done.stdout, data)

    def test_peek_creates_nothing(self):
        self.assertIn("doesn't exist", self.dmxp("peek", "jobs", code=1)[1])
        self.dmxp("status", code=1)
        self.left_behind("send:jobs", "send:mail")
        _, err = self.dmxp("peek", "job", code=1)
        self.assertIn('has no channel "job". Similar names: "jobs".', words(err))
        _, err = self.dmxp("peek", "other", code=1)
        self.assertIn('Channels: "mail", "jobs".', words(err))
        self.dmxp("peek", "7", code=1)
        self.assertEqual(len(_status.read_status(self.region)["channels"]), 2)

    def test_an_empty_channel(self):
        self.left_behind("send:jobs")
        self.assertEqual(self.dmxp("peek", "jobs", code=1), ("", 'Channel "jobs" is empty.\n'))

    def test_a_new_channel_with_a_similar_name(self):
        self.left_behind("send:jobs")
        self.assertIn('Did you mean "jobs"?', words(self.dmxp("send", "job", "x")[0]))

    def test_a_named_channel_by_its_number(self):
        self.left_behind("send:jobs", "put:jobs:1")
        for args in (["send", "255", "x"], ["peek", "255"]):
            self.assertIn('"jobs"', self.dmxp(*args, code=2)[1])

    def test_a_terminal_is_not_controlled_by_a_message(self):
        self.dmxp("send", "jobs", "a\x1b[31m\tb")
        ours, theirs = pty.openpty()
        self.addCleanup(os.close, ours)
        command = [sys.executable, "-m", "dmxp", "peek", "jobs", "--region", self.region]
        done = subprocess.run(command, stdout=theirs, env=environment(), timeout=LIMIT)
        self.assertEqual(done.returncode, 0)
        shown = os.read(ours, 1000)
        os.close(theirs)
        self.assertNotIn(b"\x1b", shown)
        self.assertIn(rb"a\x1b[31m", shown)


class Reset(Case):
    def test_nothing_to_reset(self):
        self.assertIn("nothing to reset", words(self.dmxp("reset")[0]))

    def test_deletes_and_says_how_much(self):
        self.left_behind("send:jobs", "put:jobs:3", "send:7", "put:7:1")
        self.assertIn("Deleted 4 unread messages.", words(self.dmxp("reset")[0]))
        self.dmxp("status", code=1)

    def test_refuses_while_programs_use_it(self):
        program = self.program("send:jobs", "put:jobs:1", "receive:7")
        _, err = self.dmxp("reset", code=1)
        self.assertIn(f'process {program.pid}: sends to "jobs"; receives from 7', words(err))
        self.assertEqual(self.waiting("jobs"), 1)

        _, err = self.dmxp("reset", "--force", code=2)
        self.assertIn("--yes", err)
        self.assertEqual(self.waiting("jobs"), 1)

        out, _ = self.dmxp("reset", "--force", "--yes")
        self.assertIn(f"Deleted 1 unread message. Now restart process {program.pid}.", words(out))
        self.dmxp("status", code=1)

    def answer(self, text):
        """`reset --force` in a terminal."""
        ours, theirs = pty.openpty()
        self.addCleanup(os.close, ours)
        command = [sys.executable, "-m", "dmxp", "reset", "--force", "--region", self.region]
        os.write(ours, text)
        done = subprocess.run(
            command, stdin=theirs, capture_output=True, env=environment(), timeout=LIMIT
        )
        os.close(theirs)
        self.assertIn("with 2 unread messages", words(done.stdout.decode()))
        return done.returncode

    def test_asks_in_a_terminal(self):
        self.left_behind("send:jobs", "put:jobs:2")
        for text in (b"\n", b"no\n", b"y\n", b"\x04"):
            self.assertEqual(self.answer(text), 1, text)
            self.assertEqual(self.waiting("jobs"), 2)
        self.assertEqual(self.answer(b"yes\n"), 0)
        self.dmxp("status", code=1)

    def test_a_region_that_cannot_be_read(self):
        error = _ffi.DMXPError("layout version 3; stop", _ffi.ERROR_INCOMPATIBLE_VERSION)
        with mock.patch.object(_status, "read_status", side_effect=error), \
                mock.patch.object(_status, "reset_region") as reset, \
                mock.patch("sys.stderr"), mock.patch("builtins.print"):
            self.assertEqual(cli.run(["reset"]), 1)
            reset.assert_not_called()
            self.assertEqual(cli.run(["reset", "--force", "--yes"]), 0)
            reset.assert_called_once_with(None, True)
        self.left_behind()  # so that there is something to clean up


class Usage(Case):
    def test_wrong_usage(self):
        for args in ([], ["nothing"], ["send", "jobs"], ["status", "--what"], ["peek", b"\xff"],
                     ["status", "--region", b"\xff"]):
            self.assertEqual(
                subprocess.run([sys.executable, "-m", "dmxp", *args], capture_output=True,
                               env=environment()).returncode, 2, args)
        self.left_behind()
        self.dmxp("send", " jobs", "x", code=2)
        self.dmxp("status", "--region", "x" * 41, code=2, region=False)
        self.dmxp("reset", code=2, region=False, DMXP_REGION="x" * 41)


class Doctor(Case):
    def setUp(self):
        super().setUp()
        # Tests also run in containers, where the doctor can rightly complain about /dev/shm.
        self.room = len(problems(_doctor.check_shared_memory(Machine())))

    def test_all_is_well(self):
        self.program("send:jobs", "put:jobs:1")
        self.program("receive:jobs")
        out, _ = self.dmxp("doctor", code=min(self.room, 1))
        self.assertEqual(out.count(PROBLEM), self.room, out)
        self.assertEqual("No problems found." in out, self.room == 0)

    def test_looking_for_a_missing_region_creates_none(self):
        out, _ = self.dmxp("doctor", code=1)
        self.assertIn("doesn't exist", words(out))
        self.dmxp("status", code=1)

    def test_other_regions_are_named(self):
        self.left_behind("send:jobs")
        self.assertIn(self.region, _status.region_names())
        out, _ = self.dmxp("doctor", code=1, region=False, DMXP_REGION=f"{self.region}-no")
        self.assertIn("Other regions on this machine:", words(out))

    def test_a_typo(self):
        self.program("send:jobs", "put:jobs:1")
        self.program("receive:job")
        out = words(self.dmxp("doctor", code=1)[0])
        self.assertIn('"job" has 1 receiver but no sender; nothing was ever sent to it.', out)
        self.assertIn('Did you mean "jobs"?', out)
        self.assertIn('"jobs" has 1 sender but no receiver.', out)
        self.assertIn('Did you mean "job"?', out)
        self.assertIn(f"{2 + self.room} problems found.", out)
        self.assertNotIn("SECRET", out)

    def test_dead_and_paused_programs(self):
        dead = self.program("send:jobs")
        dead.kill()
        dead.wait()
        out = words(self.dmxp("doctor", code=min(self.room, 1))[0])
        self.assertIn(f"NOTE No program uses the region now. The last to do so, process {dead.pid}", out)
        paused = self.program("send:jobs")
        paused.send_signal(signal.SIGSTOP)
        out = words(self.dmxp("doctor", code=1)[0])
        self.assertIn(f"kill -CONT {paused.pid}", out)
        self.assertNotIn(str(dead.pid), out)

    def test_wrong_settings(self):
        self.assertIn(
            "not a size", words(self.dmxp("doctor", code=1, DMXP_REGION_SIZE="64MB")[0]))
        out, _ = self.dmxp("doctor", code=1, region=False, DMXP_REGION="x" * 41)
        self.assertIn("can't be a region name", words(out))
        out, _ = self.dmxp("doctor", code=1, DMXP_LIB="/nowhere")
        self.assertIn("unset", out)
        self.left_behind()


# ---- Checks with made-up facts ----------------------------------------------


def channel(name="jobs", number=255, **changes):
    return {
        "number": number, "name": name, "state": "ok", "capacity": 8, "full": False, "waiting": 0,
        "waiting_from_before_growth": 0, "sent": 0, "lost": 0, "corrupt": 0,
        "senders": [1], "receivers": [2], **changes,
    }


def status(*channels, **changes):
    limits = {"processes": 128, "threads": 1024, "channels": 256}
    return {
        "region": "r", "layout_version": 4, "size_bytes": 128 * MB, "used_bytes": MB,
        "store": {"chunks": 1, "max_chunks": 32, "chunk_bytes": 32 * MB, "used_bytes": 0},
        "store_error": None,
        "limits": {name: {"used": 1, "max": most} for name, most in limits.items()},
        "processes": [], "channels": list(channels), **changes,
    }


def problems(findings):
    return [finding for finding in findings if finding.level == PROBLEM]


class Checks(unittest.TestCase):
    def only_problem(self, findings):
        found = problems(findings)
        self.assertEqual(len(found), 1, findings)
        self.assertTrue(found[0].fix, "every problem says what to do")
        return found[0].text + " " + found[0].fix

    def test_channels(self):
        def check(*channels):
            return _doctor.check_channels(status(*channels), None)

        self.assertEqual([finding.level for finding in check(channel())], [OK])
        for changes, text in [
            ({"senders": [], "sent": 3}, "3 messages came earlier"),
            ({"receivers": []}, "1 sender but no receiver"),
            ({"receivers": [], "full": True, "waiting": 8}, "is full (8 messages) and has 1 sender"),
            ({"full": True, "waiting": 8}, "Start more receivers"),
            ({"full": True, "waiting": 8, "senders": [], "receivers": []}, "is full"),
            ({"state": "damaged", "capacity": None, "waiting": None}, "is damaged"),
            ({"state": "interrupted", "capacity": None}, "finishes the work"),
        ]:
            self.assertIn(text, self.only_problem(check(channel(**changes))))
        for changes, text in [
            ({"senders": [], "receivers": [], "waiting": 2}, "2 messages waiting"),
            ({"receivers": [2, 3]}, "Each message goes to only one"),
            ({"lost": 1}, "lost 1 message,"),
            ({"corrupt": 2}, "skipped 2 damaged messages"),
            ({"waiting_from_before_growth": 2}, "made bigger again"),
        ]:
            found = check(channel(**changes))
            self.assertEqual([finding.level for finding in found], [OK, NOTE])
            self.assertIn(text, found[1].text)
        self.assertIn("no channels", self.only_problem(check()))
        # A number has no similar names.
        self.only_problem(check(channel(None, 7, receivers=[])))

    def test_processes(self):
        machine = Machine(platform="linux", root=Path("/nowhere"))

        def check(*states):
            processes = [{"pid": pid, "state": state} for pid, state in enumerate(states)]
            return _doctor.check_processes(status(processes=processes), machine, None)

        self.assertEqual(check("alive"), [(OK, "Programs: 1 process using the region.", "")])
        self.assertEqual([finding.level for finding in check("dead", "dead")], [NOTE])
        self.assertIn("after process 1, which died", self.only_problem(check("alive", "dead")))
        self.assertIn("lock files of process 0", self.only_problem(check("unknown")))

    def test_similar_names(self):
        names = ["jobs", "Orders", "mail", "jobs-done"]
        self.assertEqual(_doctor.similar("job", names)[0], "jobs")
        self.assertEqual(_doctor.similar("orders", names), ["Orders"])
        self.assertEqual(_doctor.similar("jobs", ["jobs"]), [])
        self.assertEqual(_doctor.similar("xyz", names), [])

    def test_limits(self):
        self.assertEqual(problems(_doctor.check_region(status(), None)), [])
        store = status()["store"]
        for changes, text in [
            ({"limits": {**status()["limits"], "processes": {"used": 120, "max": 128}}},
             "120 of at most 128 processes"),
            ({"limits": {**status()["limits"], "threads": {"used": 1000, "max": 1024}}},
             "1,000 of at most 1,024 threads"),
            ({"limits": {**status()["limits"], "channels": {"used": 256, "max": 256}}},
             "256 of at most 256 channels"),
            ({"used_bytes": 127 * MB}, "1 MB left of 128 MB"),
            ({"store": {**store, "chunks": 32, "used_bytes": 700 * MB}}, "32 of 32 blocks"),
            ({"store": None, "store_error": "it is missing; reset the region"}, "it is missing."),
        ]:
            self.assertIn(text, self.only_problem(_doctor.check_region(status(**changes), None)))
        # The last block of a small store is taken early.
        small = {**store, "chunks": 2, "max_chunks": 2, "used_bytes": 20 * MB}
        for changes in ({"store": small}, {"store": {**store, "max_chunks": None}},
                        {"used_bytes": None}):
            self.assertEqual(problems(_doctor.check_region(status(**changes), None)), [])

    def test_region_errors(self):
        machine = Machine(platform="darwin", environ={}, uid=501)
        for code, error, text in [
            (_ffi.ERROR_NOT_FOUND, "no region", "`dmxp send test hello --region 'my app'`"),
            (_ffi.ERROR_INCOMPATIBLE_VERSION,
             "shared memory has layout version 3, this build needs 4; stop all",
             "layout version 3, this build needs 4."),
            (_ffi.ERROR_INTERNAL, "Permission denied (os error 13)", "belongs to another user"),
            (_ffi.ERROR_INTERNAL,
             "waited 3s for /x/admin.lock; it was last taken by process 77", "kill -CONT 77"),
            (_ffi.ERROR_INTERNAL, "the lock files of region \"r\" were deleted; stop all",
             "were deleted. Stop all programs that use it, then run `dmxp reset --force --region"),
        ]:
            err = _ffi.DMXPError(error, code)
            found = _doctor.check_region_error(err, machine, "my app", [])
            self.assertIn(text, self.only_problem([found]))


class Linux(unittest.TestCase):
    """What can be checked about Linux on any system."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.shm = self.root / "dev/shm"
        self.shm.mkdir(parents=True)

    def machine(self, total=8192 * MB, free=None, **changes):
        stats = SimpleNamespace(
            f_blocks=total // 4096, f_frsize=4096,
            f_bavail=(total if free is None else free) // 4096,
        )
        return Machine(
            **{"platform": "linux", "root": self.root, "environ": {}, "statvfs": lambda _: stats,
               **changes})

    def write(self, path, text):
        (self.root / path).parent.mkdir(parents=True, exist_ok=True)
        (self.root / path).write_text(text)

    def test_room(self):
        def check(*args, **changes):
            return _doctor.check_shared_memory(self.machine(*args, **changes))

        found = check()
        self.assertEqual(found, [(OK, "Shared memory: /dev/shm has 8 GB of 8 GB free.", "")])
        self.assertEqual(check(total=0)[0].level, OK, "no limit")
        found = problems(check(total=64 * MB))
        self.assertIn("only 64 MB", found[0].text)
        self.assertIn("remount", found[0].fix)
        self.assertIn("nearly full: 8 MB of 1 GB free", problems(check(1024 * MB, 8 * MB))[0].text)
        missing = mock.Mock(side_effect=FileNotFoundError(2, "No such file or directory"))
        self.assertIn("can't be used", problems(check(statvfs=missing))[0].text)

    def test_containers(self):
        self.assertFalse(self.machine().in_container())
        self.assertTrue(self.machine(environ={"KUBERNETES_SERVICE_HOST": "x"}).in_container())
        self.write("proc/1/cgroup", "0::/system.slice\n")
        self.assertFalse(self.machine().in_container())
        self.write("proc/1/cgroup", "1:cpu:/docker/abc\n")
        self.assertTrue(self.machine().in_container())
        self.write("proc/1/cgroup", "0::/\n")
        self.write(".dockerenv", "")
        small, shared = _doctor.check_shared_memory(self.machine(total=64 * MB))
        self.assertIn("--shm-size", small.fix)
        self.assertEqual(shared.level, NOTE)
        self.assertIn("--ipc=container:", shared.fix)

    def test_paused_processes(self):
        self.write("proc/5/stat", "5 (a) b) T 1 5")
        self.write("proc/6/stat", "6 (T) S 1 6")
        self.assertEqual(self.machine().paused([5, 6, 7]), [5])

    def test_a_region_of_another_user(self):
        self.write("dev/shm/dmxp_alloc_v2", "")
        err = _ffi.DMXPError("lock directory must be private", _ffi.ERROR_INTERNAL)
        other = os.geteuid() + 4_000_000
        found = _doctor.check_region_error(err, self.machine(uid=other), None, [])
        self.assertIn(f"(ID {os.geteuid()})", found.text)
        self.assertIn(f"You are user with ID {other}", found.text)
        found = _doctor.check_region_error(err, self.machine(), None, [])
        self.assertNotIn("belongs to", found.text)

    def test_region_names(self):
        def header(name, magic=_status._MAGIC, state=2):
            return _status._HEADER.pack(magic, 4, 256, 0, state, name) + b"more"

        for file, data in {
            "dmxp_r_1": header("é".encode()), "dmxp_r_2": header(b"b", state=3),
            "dmxp_r_3": header(b"c", magic=1), "dmxp_r_4": b"short", "other": header(b"d"),
            "dmxp_alloc_v2": header(b"default"),
        }.items():
            (self.shm / file).write_bytes(data)
        (self.shm / "dmxp_r_5.locks").mkdir()
        self.assertEqual(_status.region_names("linux", self.shm), ["default", "é"])


if __name__ == "__main__":
    unittest.main()
