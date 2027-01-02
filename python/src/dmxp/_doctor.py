"""The checks of `dmxp doctor`. Nothing here changes a region, or shows what a message says."""

from __future__ import annotations

import difflib
import hashlib
import os
import pwd
import re
import shlex
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Mapping, NamedTuple, Optional

from . import _ffi, _status
from ._ffi import DMXPError

OK, PROBLEM, NOTE = "OK", "PROBLEM", "NOTE"

MB = 1024 * 1024
STORE_CHUNK = 32 * MB
SLOT = 1088  # bytes that a channel needs for each message it can hold
DEFAULT_CAPACITY = 1024
NEARLY_FULL = 0.9


class Finding(NamedTuple):
    level: str
    text: str
    fix: str = ""


@dataclass
class Machine:
    """Where to look. Tests replace parts of it."""

    platform: str = sys.platform
    root: Path = Path("/")
    environ: Mapping[str, str] = field(default_factory=lambda: os.environ)
    uid: int = field(default_factory=os.geteuid)
    statvfs: Callable[[Path], Any] = os.statvfs

    @property
    def shm(self) -> Path:
        return self.root / "dev/shm"

    def read(self, path: str) -> str:
        try:
            return (self.root / path).read_text(errors="replace")
        except OSError:
            return ""

    def in_container(self) -> bool:
        return (
            any((self.root / path).exists() for path in (".dockerenv", "run/.containerenv"))
            or "KUBERNETES_SERVICE_HOST" in self.environ
            or bool(re.search("docker|kubepods|containerd|lxc", self.read("proc/1/cgroup")))
        )

    def paused(self, pids: List[int]) -> List[int]:
        """Which of the processes are paused. Leaves out those that we can't look at."""
        if self.platform != "darwin":
            # "pid (command) state ...", where the command can contain anything.
            stats = ((pid, self.read(f"proc/{pid}/stat").rpartition(")")[2]) for pid in pids)
            return [pid for pid, stat in stats if stat.strip()[:1] in ("T", "t")]
        if not pids:
            return []
        command = ["ps", "-o", "pid=,stat=", "-p", ",".join(map(str, pids))]
        try:
            output = subprocess.run(command, capture_output=True, text=True, timeout=5).stdout
        except (OSError, subprocess.SubprocessError):
            return []
        lines = (line.split() for line in output.splitlines())
        return [int(pid) for pid, stat in lines if stat.startswith("T")]


# ---- Words ------------------------------------------------------------------


def size(count: int) -> str:
    for unit, name in ((1024 * MB, "GB"), (MB, "MB"), (1024, "KB")):
        if count >= unit:
            return f"{count / unit:.1f}".replace(".0", "") + f" {name}"
    return f"{count} bytes"


def count(number: int, thing: str) -> str:
    plural = thing + ("es" if thing.endswith("s") else "s")
    return f"{number:,} {thing if number == 1 else plural}"


def printable(name: str) -> str:
    """Names can hold characters that would confuse a terminal, or that it can't show."""
    encoding = getattr(sys.stdout, "encoding", None) or "utf-8"

    def can_show(ch: str) -> bool:
        return ch.isprintable() and ch.encode(encoding, "ignore") != b""

    return "".join(ch if can_show(ch) else f"\\u{ord(ch):04x}" for ch in name)


def quoted(name: str) -> str:
    return f'"{printable(name)}"'


def label(channel: Dict[str, Any]) -> str:
    """How to call a channel: its name, or its number if it has none."""
    return str(channel["number"]) if channel["name"] is None else quoted(channel["name"])


def processes(pids: Iterable[int]) -> str:
    pids = list(pids)
    listed = ", ".join(map(str, pids[:5])) + (", ..." if len(pids) > 5 else "")
    return ("process " if len(pids) == 1 else "processes ") + listed


def similar(name: str, others: Iterable[str]) -> List[str]:
    """Those of the other names that could be the same one, typed differently."""
    others = [other for other in others if other != name]
    folded = [other.casefold() for other in others]
    close = difflib.get_close_matches(name.casefold(), folded, n=3, cutoff=0.6)
    return [other for other, fold in zip(others, folded) if fold in close][:3]


def command(words: str, region: Optional[str]) -> str:
    """A `dmxp` command for the user to run, on the region that they asked about."""
    option = f" --region {printable(shlex.quote(region))}" if region else ""
    return f"`dmxp {words}{option}`"


# ---- Checks -----------------------------------------------------------------


def check_settings(machine: Machine) -> List[Finding]:
    text = machine.environ.get("DMXP_REGION_SIZE", "")
    if not text:
        return []
    match = re.fullmatch(r"\+?([0-9]+)([kKmMgG]?)", text)
    unit = {"": 1, "k": 1024, "m": MB, "g": 1024 * MB}
    if match and MB <= int(match[1]) * unit[match[2].lower()] < 2**64:
        return []
    return [Finding(
        PROBLEM,
        f"DMXP_REGION_SIZE is {quoted(text)}, which is not a size. No program can create a region.",
        "Set it to a number of bytes, or a whole number with K, M or G. At least 1M; for example "
        "64M.",
    )]


def check_shared_memory(machine: Machine) -> List[Finding]:
    if machine.platform == "darwin":
        return [Finding(OK, "Shared memory: macOS sets no size limit for it.")]
    container = machine.in_container()
    findings = []
    try:
        stats = machine.statvfs(machine.shm)
    except OSError as err:
        fix = "Mount a tmpfs there: `mount -t tmpfs -o size=2g tmpfs /dev/shm` (as root)."
        return [Finding(PROBLEM, f"/dev/shm can't be used: {err.strerror}.", fix)]
    total, free = stats.f_blocks * stats.f_frsize, stats.f_bavail * stats.f_frsize
    bigger = (
        "Start the container with more: `docker run --shm-size=2g`, or `shm_size: 2gb` in a Compose "
        "file. On Kubernetes, mount an emptyDir with `medium: Memory` at /dev/shm."
        if container
        else "Make it bigger: `mount -o remount,size=2g /dev/shm` (as root)."
    )
    if total and total < 128 * MB:
        text = f"/dev/shm is only {size(total)}. That is enough for a few small channels."
        findings.append(Finding(PROBLEM, text, bigger))
    # A new region and a new block for large messages both need room.
    if total and free < STORE_CHUNK:
        findings.append(Finding(
            PROBLEM,
            f"/dev/shm is nearly full: {size(free)} of {size(total)} free. Sending large messages "
            f"needs blocks of {size(STORE_CHUNK)}.",
            "Receive the messages that wait, and delete what other programs left in /dev/shm. Don't "
            f"delete files of DMXP by hand. {bigger}",
        ))
    if not findings:
        room = f"{size(free)} of {size(total)} free" if total else "no size limit"
        findings.append(Finding(OK, f"Shared memory: /dev/shm has {room}."))
    if container:
        findings.append(Finding(
            NOTE,
            "This is a container. Unless it was started to share /dev/shm, programs outside it, or "
            "in other containers, can't exchange messages with it.",
            "To share: start one container with --ipc=shareable and the others with "
            "--ipc=container:NAME, all with the same user ID.",
        ))
    return findings


def _other_owner(machine: Machine, region: str) -> Optional[int]:
    """The user ID of whoever made the region, if it isn't us. Linux only."""
    hashed = hashlib.sha256(region.encode("utf-8", "surrogateescape")).hexdigest()[:10]
    name = "dmxp_alloc_v2" if region == "default" else f"dmxp_r_{hashed}"
    try:
        owner = (machine.shm / name).stat().st_uid
    except OSError:
        return None
    return None if owner == machine.uid else owner


def _user(uid: int) -> str:
    try:
        return f"{pwd.getpwuid(uid).pw_name} (ID {uid})"
    except KeyError:
        return f"with ID {uid}"


def check_region_error(
    err: DMXPError, machine: Machine, region: Optional[str], others: List[str]
) -> Finding:
    """Why the region can't be looked at."""
    name = region or machine.environ.get("DMXP_REGION") or "default"
    shown = quoted(name)
    text = str(err)
    reset = f"Stop all programs that use it, then run {command('reset --force', region)}."
    if err.code == _ffi.ERROR_NOT_FOUND:
        fix = f"Start your programs, or try it: {command('send test hello', region)}."
        others = [other for other in others if other != name]
        if others:
            fix += f" If they use another region, set DMXP_REGION to it. {_regions_here(others)}"
        return Finding(PROBLEM, f"Region {shown} doesn't exist: no program has used it yet.", fix)
    if err.code == _ffi.ERROR_INVALID_ARG:
        fix = "Set DMXP_REGION, or --region, to a name of 1 to 40 bytes."
        return Finding(PROBLEM, f"{shown} can't be a region name.", fix)
    owner = None if machine.platform == "darwin" else _other_owner(machine, name)
    if owner is not None or "os error 13" in text:
        whose = "another user" if owner is None else f"user {_user(owner)}"
        return Finding(
            PROBLEM,
            f"Region {shown} belongs to {whose}. You are user {_user(machine.uid)}.",
            "Run all programs that share a region as the same user.",
        )
    if err.code == _ffi.ERROR_INCOMPATIBLE_VERSION:
        return Finding(
            PROBLEM,
            f"Region {shown} was made by another version of DMXP: {_sentence(err)}.",
            f"Use one version of DMXP in all programs. To start again without the messages: {reset}",
        )
    holder = re.search(r"admin\.lock; it was last taken by process (\d+)", text)
    if holder:
        pid = holder[1]
        return Finding(
            PROBLEM,
            f"Region {shown} is locked, probably by process {pid}, which seems to be paused.",
            f"Resume it (`kill -CONT {pid}`) or stop it.",
        )
    return Finding(PROBLEM, f"Region {shown} can't be used: {_sentence(err)}.", reset)


def _sentence(err: DMXPError) -> str:
    """The library's text, without our error number and without its advice."""
    return re.sub(r" \(error -?\d+\)$", "", str(err)).partition(";")[0].rstrip(".")


def _regions_here(names: List[str]) -> str:
    more = f" and {len(names) - 5} more" if len(names) > 5 else ""
    return f"Other regions on this machine: {', '.join(map(quoted, names[:5]))}{more}."


def check_region(status: Dict[str, Any], region: Optional[str]) -> List[Finding]:
    """Limits, and the store for large messages."""
    findings = [Finding(
        OK,
        f"Region {quoted(status['region'])}: can be used (layout version "
        f"{status['layout_version']}).",
    )]
    bigger = (
        f"For a bigger region, stop all programs, run {command('reset', region)} and set "
        "DMXP_REGION_SIZE, for example to 512M."
    )
    advice = {
        "processes": "Let fewer processes use this region, or spread them over several regions.",
        "threads": "Send and receive from fewer threads.",
        "channels": f"Use fewer channels, or a second region. {command('reset', region)} removes "
        "them all.",
    }
    problems = []
    for what, fix in advice.items():
        used, most = status["limits"][what]["used"], status["limits"][what]["max"]
        if used >= NEARLY_FULL * most:
            problems.append(Finding(PROBLEM, f"{used:,} of at most {most:,} {what} in use.", fix))
    if status["used_bytes"] is not None:
        free = status["size_bytes"] - status["used_bytes"]
        if free < SLOT * DEFAULT_CAPACITY:
            text = (
                f"The region has {size(free)} left of {size(status['size_bytes'])}. A new channel "
                f"of {DEFAULT_CAPACITY:,} messages needs {size(SLOT * DEFAULT_CAPACITY)}."
            )
            problems.append(Finding(PROBLEM, text, f"Use a smaller capacity. {bigger}"))
    store = status["store"]
    if store is None:
        problems.append(Finding(
            PROBLEM,
            f"Large messages can't be used: {status['store_error'].partition('; reset')[0]}.",
            f"Stop all programs that use the region, then run {command('reset --force', region)}.",
        ))
    elif store["max_chunks"]:
        most = store["max_chunks"] * store["chunk_bytes"]
        blocks = store["chunks"] / store["max_chunks"]
        filled = store["used_bytes"] / most
        # A message that doesn't fit starts a new block, so blocks can be taken and not full. But a
        # store of few blocks takes its last one early.
        if filled >= NEARLY_FULL or (blocks >= NEARLY_FULL and filled >= 0.5):
            problems.append(Finding(
                PROBLEM,
                f"The store for large messages is nearly full: {store['chunks']} of "
                f"{store['max_chunks']} blocks of {size(store['chunk_bytes'])}.",
                "Receive the large messages that wait. Sending more fails until then.",
            ))
    return findings + (problems or [Finding(OK, "Limits: none is nearly reached.")])


def check_processes(
    status: Dict[str, Any], machine: Machine, region: Optional[str]
) -> List[Finding]:
    by_state: Dict[str, List[int]] = {"alive": [], "dead": [], "unknown": []}
    for process in status["processes"]:
        by_state.setdefault(process["state"], []).append(process["pid"])
    findings = []
    dead = processes(by_state["dead"])
    if by_state["dead"] and by_state["alive"]:
        findings.append(Finding(
            PROBLEM,
            f"The programs that run should have cleaned up after {dead}, which died, but haven't.",
            "One of them is probably paused. Resume it, or restart them all.",
        ))
    elif by_state["dead"]:
        findings.append(Finding(
            NOTE,
            f"No program uses the region now. The last to do so, {dead}, ended without closing "
            "it: stopped by a signal, or crashed. The next program that opens it cleans up.",
        ))
    if by_state["unknown"]:
        findings.append(Finding(
            PROBLEM,
            f"The lock files of {processes(by_state['unknown'])} are missing or were replaced, so "
            "nobody can tell if it still runs.",
            "Stop all programs that use the region, then run "
            f"{command('reset --force', region)}. Never delete lock files.",
        ))
    for pid in machine.paused(by_state["alive"]):
        findings.append(Finding(
            PROBLEM,
            f"Process {pid} is paused, by a debugger or a signal. Others may wait for it.",
            f"Resume it (`kill -CONT {pid}`) or stop it.",
        ))
    if not findings:
        text = f"Programs: {count(len(by_state['alive']), 'process')} using the region."
        findings.append(Finding(OK, text))
    return findings


def check_channels(status: Dict[str, Any], region: Optional[str]) -> List[Finding]:
    channels = status["channels"]
    findings = []
    good = 0
    for channel in channels:
        found = _check_channel(channel, channels, region)
        findings += found
        good += not any(finding.level == PROBLEM for finding in found)
    if not channels:
        fix = f"Start your programs, or try it: {command('send test hello', region)}."
        return [Finding(PROBLEM, "The region has no channels: nobody sends or receives.", fix)]
    if good == len(channels):
        findings.insert(0, Finding(OK, f"{count(good, 'channel')} without problems."))
    return findings


def _check_channel(
    channel: Dict[str, Any], channels: List[Dict[str, Any]], region: Optional[str]
) -> List[Finding]:
    title = f"Channel {label(channel)}"
    if channel["state"] == "damaged":
        return [Finding(
            PROBLEM,
            f"{title} is damaged: a program wrote over its memory.",
            f"Stop all programs that use the region, then run {command('reset --force', region)}. "
            "This deletes all messages.",
        )]
    if channel["state"] != "ok":
        return [Finding(
            PROBLEM,
            f"{title} was being made bigger when the process that did it died.",
            "Start any program that uses the region. It finishes the work.",
        )]

    senders, receivers = len(channel["senders"]), len(channel["receivers"])
    waiting = channel["waiting"]
    findings = []
    if receivers and not senders:
        sent = channel["sent"]
        before = f"{count(sent, 'message')} came earlier" if sent else "nothing was ever sent to it"
        fix = _did_you_mean(channel, channels, lambda other: other["senders"] or other["sent"])
        findings.append(Finding(
            PROBLEM,
            f"{title} has {count(receivers, 'receiver')} but no sender; {before}.",
            fix + "Start the program that sends to it.",
        ))
    elif senders and not receivers:
        fix = _did_you_mean(channel, channels, lambda other: other["receivers"])
        full = f" is full ({count(waiting, 'message')}) and" if channel["full"] else ""
        findings.append(Finding(
            PROBLEM,
            f"{title}{full} has {count(senders, 'sender')} but no receiver.",
            fix + "Start the program that receives from it.",
        ))
    elif channel["full"]:
        findings.append(Finding(
            PROBLEM,
            f"{title} is full ({count(waiting, 'message')}), so sending waits and then fails.",
            "Start more receivers, or make them faster. For short bursts, open the channel with a "
            "larger capacity."
            if receivers
            else "Start a program that receives from it.",
        ))
    elif waiting and not receivers:
        findings.append(Finding(
            NOTE,
            f"{title} has {count(waiting, 'message')} waiting, and no program uses it. The next "
            "receiver gets these first.",
        ))
    if receivers > 1:
        findings.append(Finding(
            NOTE,
            f"{title} has {receivers} receivers. Each message goes to only one of them. If all "
            "should get it, give each its own channel.",
        ))
    if channel["lost"]:
        text = f"{title} has lost {count(channel['lost'], 'message')}, because receivers died."
        findings.append(Finding(NOTE, text))
    if channel["corrupt"]:
        text = f"{title} has skipped {count(channel['corrupt'], 'damaged message')}."
        findings.append(Finding(NOTE, text))
    if channel["waiting_from_before_growth"]:
        findings.append(Finding(
            NOTE,
            f"{title} can't be made bigger again until "
            f"{count(channel['waiting_from_before_growth'], 'older message')} are received.",
        ))
    return findings


def _did_you_mean(
    channel: Dict[str, Any],
    channels: List[Dict[str, Any]],
    suits: Callable[[Dict[str, Any]], Any],
) -> str:
    if channel["name"] is None:
        return ""
    others = [other["name"] for other in channels if other["name"] and suits(other)]
    close = similar(channel["name"], others)
    return f"Did you mean {' or '.join(map(quoted, close))}? " if close else ""


# ---- All of them ------------------------------------------------------------


def _look(region: Optional[str]) -> Dict[str, Any]:
    """The status, after programs that run have had time to clean up after one that just died."""
    status = _status.read_status(region)
    states = {process["state"] for process in status["processes"]}
    if {"alive", "dead"} <= states:
        time.sleep(1.5)
        status = _status.read_status(region)
    return status


def diagnose(region: Optional[str] = None, machine: Optional[Machine] = None) -> List[Finding]:
    machine = machine or Machine()
    try:
        _ffi.library()
    except DMXPError as err:
        fix = "Install the package again. If you set DMXP_LIB, correct or unset it."
        return [Finding(PROBLEM, f"The DMXP library can't be used: {err}.", fix)]
    findings = check_settings(machine) + check_shared_memory(machine)
    others = _status.region_names(machine.platform, machine.shm)
    try:
        status = _look(region)
    except DMXPError as err:
        return findings + [check_region_error(err, machine, region, others)]
    findings += check_region(status, region)
    findings += check_processes(status, machine, region)
    findings += check_channels(status, region)

    unpaired = not status["channels"] or any(
        channel["state"] == "ok" and bool(channel["senders"]) != bool(channel["receivers"])
        for channel in status["channels"]
    )
    others = [other for other in others if other != status["region"]]
    if unpaired and others:
        text = f"{_regions_here(others)} Programs meet only if they use the same region."
        findings.append(Finding(NOTE, text))
    return findings
