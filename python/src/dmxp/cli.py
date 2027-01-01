"""The `dmxp` command: look at a region, try a channel, reset, and find out what is wrong."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import textwrap
import unicodedata
from typing import Any, Dict, List, NoReturn, Optional, Sequence

from . import Consumer, DMXPError, NotFound, Producer, _doctor, _ffi, _status
from ._doctor import command, count, label, printable, processes, quoted, similar, size

WIDTH = 80
FAILED, WRONG_USAGE = 1, 2
MOST_SHOWN = 4096  # bytes of a message that `peek` shows on a terminal


class Failure(Exception):
    """Ends the command with this text and exit code."""

    def __init__(self, text: str, code: int = FAILED) -> None:
        super().__init__(text)
        self.code = code


def wrap(text: str, first: str = "", rest: str = "") -> str:
    """Lines for a terminal. Keeps a `command` on one line, so that it can be copied."""
    text = re.sub("`[^`]*`", lambda command: command[0].replace(" ", "\xa0"), text)
    return textwrap.fill(
        text, WIDTH, initial_indent=first, subsequent_indent=rest,
        break_long_words=False, break_on_hyphens=False,
    ).replace("\xa0", " ")


def _find(region: Optional[str]) -> Optional[Dict[str, Any]]:
    """The region's status, or None if there is no such region."""
    try:
        return _status.read_status(region)
    except NotFound:
        return None


def _shown_region(region: Optional[str]) -> str:
    return quoted(region or os.environ.get("DMXP_REGION") or "default")


def _no_region(region: Optional[str]) -> Failure:
    return Failure(
        f"Region {_shown_region(region)} doesn't exist: no program has used it yet. To try it: "
        f"{command('send test hello', region)}"
    )


# ---- status -----------------------------------------------------------------


def _columns(text: str) -> int:
    """How wide the text is on a terminal."""
    wide = sum(unicodedata.east_asian_width(ch) in "WF" for ch in text)
    return len(text) + wide - sum(unicodedata.combining(ch) != 0 for ch in text)


def _fit(text: str, width: int) -> str:
    """Exactly this wide."""
    if _columns(text) > width:
        while _columns(text) > width - 3:
            text = text[:-1]
        text += "..."
    return text + " " * (width - _columns(text))


def _users(pids: List[int]) -> str:
    if not pids:
        return "none"
    return f"{len(pids)}: " + ", ".join(map(str, pids))


def _table(channels: List[Dict[str, Any]]) -> List[str]:
    rows = [("CHANNEL", "NUMBER", "WAITING", "CAPACITY", "SENT", "SENDERS", "RECEIVERS")]
    for channel in channels:
        name = "-" if channel["name"] is None else printable(channel["name"])
        if channel["state"] == "ok":
            numbers = [str(channel[key]) for key in ("waiting", "capacity", "sent")]
        else:
            numbers = [channel["state"], "-", "-"]
        users = [_users(channel[key]) for key in ("senders", "receivers")]
        rows.append((name, str(channel["number"]), *numbers, *users))
    widths = [max(_columns(row[i]) for row in rows) for i in range(len(rows[0]))]
    gaps = 2 * (len(widths) - 1)
    # Shorten whatever is widest. Names and process IDs can be long, numbers can't.
    while sum(widths) + gaps > WIDTH:
        widest = max((0, 5, 6), key=lambda i: widths[i])
        if widths[widest] <= 9:
            break
        widths[widest] -= 1
    return ["  ".join(map(_fit, row, widths)).rstrip() for row in rows]


def show_status(args: argparse.Namespace) -> int:
    status = _find(args.region)
    if status is None:
        raise _no_region(args.region)
    if args.json:
        print(json.dumps(status, indent=2))
        return 0
    used = "?" if status["used_bytes"] is None else size(status["used_bytes"])
    alive = sum(process["state"] != "dead" for process in status["processes"])
    dead = len(status["processes"]) - alive
    print(wrap(
        f"Region {quoted(status['region'])}: {used} of {size(status['size_bytes'])} used, "
        f"{count(alive, 'process')}" + (f", {dead} dead" if dead else "")
    ))
    store = status["store"]
    if store is None:
        print(wrap(f"Large messages: {status['store_error']}"))
    else:
        most = f" of at most {size(store['max_chunks'] * store['chunk_bytes'])}"
        print(f"Store for large messages: {size(store['chunks'] * store['chunk_bytes'])}"
              f"{most if store['max_chunks'] else ''}")
    print()
    if not status["channels"]:
        print(wrap(f"No channels yet. To try one: {command('send test hello', args.region)}"))
        return 0
    print("\n".join(_table(status["channels"])))
    return 0


# ---- send and peek ----------------------------------------------------------


def _find_channel(status: Dict[str, Any], key: str) -> Optional[Dict[str, Any]]:
    """The channel that this key means: digits are a number, as everywhere in DMXP."""
    is_number = re.fullmatch("[0-9]+", key) is not None
    for channel in status["channels"]:
        if (channel["number"] == int(key)) if is_number else (channel["name"] == key):
            return channel
    return None


def _similar_channels(status: Dict[str, Any], key: str) -> str:
    names = [channel["name"] for channel in status["channels"] if channel["name"]]
    close = similar(key, names)
    if close:
        return f"Similar names: {', '.join(map(quoted, close))}."
    labels = [label(channel) for channel in status["channels"]]
    if not labels:
        return "The region has no channels."
    return f"Channels: {', '.join(labels[:8])}{', ...' if len(labels) > 8 else ''}."


def send(args: argparse.Namespace) -> int:
    if args.text == "-":
        data = sys.stdin.buffer.read()
    else:
        data = os.fsencode(args.text)
    before = _find(args.region) or {"channels": []}
    with Producer(args.channel, region=args.region) as producer:
        producer.send(data)
    text = f"Sent {count(len(data), 'byte')} to channel {_shown_key(args.channel)}."
    channel = _find_channel(before, args.channel)
    if channel is None:
        text += " The channel is new."
        close = similar(args.channel, [c["name"] for c in before["channels"] if c["name"]])
        if close:
            text += f" Did you mean {' or '.join(map(quoted, close))}?"
    if channel is None or not channel["receivers"]:
        text += " No program receives from it now; the message waits."
    print(wrap(text))
    return 0


def _shown_key(key: str) -> str:
    return key if re.fullmatch("[0-9]+", key) else quoted(key)


def peek(args: argparse.Namespace) -> int:
    status = _find(args.region)
    if status is None:
        raise _no_region(args.region)
    # Opening a channel would create it.
    channel = _find_channel(status, args.channel)
    if channel is None:
        raise Failure(
            f"Region {quoted(status['region'])} has no channel {_shown_key(args.channel)}. "
            + _similar_channels(status, args.channel)
        )
    message = None
    if channel["waiting"] != 0:
        with Consumer(args.channel, region=args.region) as consumer:
            message = consumer.peek()
    if message is None:
        raise Failure(f"Channel {label(channel)} is empty.")
    _show(bytes(message))
    return 0


def _show(data: bytes) -> None:
    if not sys.stdout.isatty():
        # For another program: exactly what was sent.
        sys.stdout.buffer.write(data)
        sys.stdout.buffer.flush()
        return
    # For a person. A message must not be able to control the terminal.
    shown = data[:MOST_SHOWN]
    try:
        text = data.decode("utf-8")[:MOST_SHOWN]
        print("".join(ch if ch in "\n\t" or ch.isprintable() else repr(ch)[1:-1] for ch in text))
    except UnicodeDecodeError:
        print(f"{shown.hex(' ')}\n({count(len(data), 'byte')}, not text)")
    if len(data) > MOST_SHOWN:
        print(f"(the start of {count(len(data), 'byte')})")


# ---- reset ------------------------------------------------------------------


def reset(args: argparse.Namespace) -> int:
    shown = _shown_region(args.region)
    using: List[Dict[str, Any]] = []
    try:
        status = _status.read_status(args.region)
    except DMXPError as err:
        if err.code == _ffi.ERROR_NOT_FOUND:
            print(wrap(f"Region {shown} doesn't exist, so there is nothing to reset."))
            return 0
        if err.code == _ffi.ERROR_INVALID_ARG:
            raise
        # Another version, or damaged.
        if not args.force:
            raise Failure(
                f"{err}\nIt can't be told which programs use region {shown}, or how many "
                f"messages it holds. Stop them all, then run {command('reset --force', args.region)}."
            ) from err
        unread = "an unknown number of unread messages"
    else:
        waiting = sum(channel["waiting"] or 0 for channel in status["channels"])
        unread = count(waiting, "unread message")
        if any(channel["state"] != "ok" for channel in status["channels"]):
            unread = f"at least {unread}"
        using = [process for process in status["processes"] if process["state"] != "dead"]

    if using and not args.force:
        lines = [f"Region {shown} is in use, so it was not reset:"]
        lines += [_usage(process, status) for process in using]
        lines.append(f"Stop these programs first. {command('reset --force', args.region)} resets "
                     "anyway; then they must be restarted.")
        raise Failure("\n".join(lines))
    if args.force and not args.yes:
        if not sys.stdin.isatty():
            raise Failure("Nobody can be asked to confirm here. Add --yes to reset.", WRONG_USAGE)
        used_by = f" It is used by {processes(p['pid'] for p in using)}." if using else ""
        print(wrap(f"This deletes region {shown} with {unread}.{used_by}"))
        try:
            answer = input("Type yes to go on: ")
        except EOFError:
            answer = ""
        if answer.strip().lower() != "yes":
            raise Failure("Not reset.")
    _status.reset_region(args.region, args.force)
    text = f"Region {shown} was reset. Deleted {unread}."
    if using:
        text += f" Now restart {processes(process['pid'] for process in using)}."
    print(wrap(text))
    return 0


def _usage(process: Dict[str, Any], status: Dict[str, Any]) -> str:
    """What a process does in the region."""
    labels = {channel["number"]: label(channel) for channel in status["channels"]}
    uses = [
        f"{verb} " + ", ".join(labels.get(number, str(number)) for number in process[key])
        for verb, key in (("sends to", "sends_to"), ("receives from", "receives_from"))
        if process[key]
    ]
    indent = f"  process {process['pid']}"
    return wrap(f"{indent}: {'; '.join(uses) or 'has it open'}", "", "    ")


# ---- doctor -----------------------------------------------------------------


def doctor(args: argparse.Namespace) -> int:
    findings = _doctor.diagnose(args.region)
    indent = " " * 9
    for finding in findings:
        print(wrap(finding.text, f"{finding.level:<9}", indent))
        if finding.fix:
            print(wrap(f"To do: {finding.fix}" if finding.level == _doctor.PROBLEM else finding.fix,
                       indent, indent))
    problems = sum(finding.level == _doctor.PROBLEM for finding in findings)
    print(f"\n{count(problems, 'problem')} found." if problems else "\nNo problems found.")
    return FAILED if problems else 0


# ---- main -------------------------------------------------------------------


def _name(text: str) -> str:
    """An argument that names something."""
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        raise argparse.ArgumentTypeError("not valid UTF-8") from None
    return text


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dmxp", description="Look at DMXP channels and find out why messages don't arrive."
    )
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--region", metavar="R", type=_name, help="default: DMXP_REGION, or else the region \"default\""
    )
    commands = parser.add_subparsers(dest="command", metavar="COMMAND", required=True)

    def add(name: str, run: Any, text: str) -> argparse.ArgumentParser:
        sub = commands.add_parser(name, parents=[common], help=text, description=text)
        sub.set_defaults(run=run)
        return sub

    sub = add("status", show_status, "Show the channels, what waits in them, and who uses them.")
    sub.add_argument("--json", action="store_true", help="for programs; see dmxp.h for the fields")
    sub = add("send", send, "Send one message. Creates the channel if it is missing.")
    sub.add_argument("channel", type=_name, help="name or number")
    sub.add_argument("text", help="the message, or - to read it from standard input")
    sub = add("peek", peek, "Show the next message of a channel, without taking it.")
    sub.add_argument("channel", type=_name, help="name or number")
    sub = add("reset", reset, "Delete a region with all its channels and messages.")
    sub.add_argument("--force", action="store_true", help="even while programs use it")
    sub.add_argument("--yes", action="store_true", help="with --force: don't ask")
    add("doctor", doctor, "Find out what is wrong, and what to do. Exit code 1: found a problem.")
    return parser


def run(argv: Optional[Sequence[str]] = None) -> int:
    args = _parser().parse_args(argv)
    try:
        return args.run(args)
    except Failure as err:
        text, code = str(err), err.code
    except DMXPError as err:
        text, code = str(err), WRONG_USAGE if err.code == _ffi.ERROR_INVALID_ARG else FAILED
    sys.stdout.flush()
    for line in text.splitlines():
        print(line if line.startswith(" ") else wrap(line), file=sys.stderr)
    return code


def main() -> NoReturn:
    for stream in (sys.stdout, sys.stderr):
        # A name must not make the command fail where the terminal can't show it.
        stream.reconfigure(errors="backslashreplace")  # type: ignore[union-attr]
    try:
        code = run()
        sys.stdout.flush()
    except KeyboardInterrupt:
        code = 130
    except BrokenPipeError:
        # Whoever read our output has seen enough, as with `dmxp status | head -1`.
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        code = 0
    sys.exit(code)
