#!/usr/bin/env python3
"""Do what the documentation tells a new user to do, and check that it works.

    scripts/follow-docs.py rust|python|go|c|containers
    scripts/follow-docs.py --print rust|python|go|c|containers

Takes the commands, the programs and what they should print out of README.md and the guides in
docs/, makes a bash script of them, and runs it in a temporary folder, or prints it. So a mistake in the documentation is an error here. So is a
block in the sections that are followed but that no step uses, and a sentence that a step needs
and can't find.

The `git clone` lines get the last commit of this checkout and of the store next to it, or of the
folder DMXP_SOURCE that holds both, and never anything from the network. Needs git, and what the
documentation asks for. Uses shared memory: when run from here in the region DMXP_REGION or one
of its own, and the printed script in the default region.
"""

import argparse
import os
import re
import shlex
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent

PRELUDE = r"""#!/usr/bin/env bash
set -euo pipefail
top=$(mktemp -d)
trap 'rm -rf "$top"' EXIT

# Clone from here. Any other address fails.
export GIT_CONFIG_GLOBAL=$top/gitconfig GIT_ALLOW_PROTOCOL=file
git config --global url."file://${DMXP_SOURCE:?}/".insteadOf @GITHUB@/
git config --global --add safe.directory '*'
git config --global advice.detachedHead false
# The output goes to a file, and Python would keep it back.
export PYTHONUNBUFFERED=1

compare() { # EXPECTED ACTUAL
    diff <(echo "$1") <(echo "$2") && return
    echo "The program did not print what the documentation says (left)." >&2
    exit 1
}

# Runs a program that ends by itself.
prints() { # EXPECTED COMMAND
    echo "\$ $2"
    local output
    output=$(bash -c "$2")
    echo "$output"
    compare "$1" "$output"
}

# Runs a command again until its output has the words; line breaks may differ. Its exit code
# doesn't matter: that of `dmxp doctor` says whether it found a problem.
shows() { # WORDS COMMAND
    echo "\$ $2"
    local output
    for _ in $(seq 30); do
        output=$(bash -c "$2" 2>&1) || true
        if [[ "$(echo "$output" | tr -s ' \n' ' ')" = *"$1"* ]]; then
            echo "$output"
            return
        fi
        sleep 1
    done
    echo "$output"
    echo "This does not have the words that the documentation has: $1" >&2
    exit 1
}

# Runs a program that waits for ever, and stops it like Ctrl-C after it printed the lines.
prints_and_waits() { # EXPECTED COMMAND
    echo "\$ $2"
    local pid lines
    lines=$(echo "$1" | wc -l)
    set -m # a process group of its own, which gets the signal
    bash -c "$2" >"$top/output" &
    pid=$!
    set +m
    for _ in $(seq 1500); do
        [ "$(wc -l <"$top/output")" -lt "$lines" ] && kill -0 "$pid" 2>/dev/null || break
        sleep 0.2
    done
    sleep 1 # for a line too many
    if ! kill -INT -- "-$pid" 2>/dev/null; then
        echo "The program ended, but should wait for more." >&2
        exit 1
    fi
    for _ in $(seq 50); do kill -0 -- "-$pid" 2>/dev/null || break; sleep 0.2; done
    kill -KILL -- "-$pid" 2>/dev/null || true
    wait "$pid" || true
    cat "$top/output"
    compare "$1" "$(cat "$top/output")"
}
"""


class Section:
    """A part of a Markdown file, up to the next heading of the same or a higher level."""

    def __init__(self, file, heading):
        self.where = f"{file}, section {heading!r}"
        found = re.search(
            rf"^(#+) {re.escape(heading)}\n(.*?)(?=^#{{1,6}} |\Z)",
            self._hide_comments((REPO / file).read_text()), re.M | re.S)
        if not found:
            sys.exit(f"{self.where}: not found")
        # Odd parts are blocks, each after the text that leads to it.
        parts = re.split(r"^```(\w*)\n(.*?)^```\n", found[2].replace("\0", "#"), flags=re.M | re.S)
        self.text = " ".join("\n".join(parts[::3]).split())
        self.blocks = list(zip(parts[0::3], parts[1::3], parts[2::3]))

    @staticmethod
    def _hide_comments(text):
        """A line that starts with # inside a block is not a heading."""
        return re.sub(r"^```.*?^```$", lambda block: block[0].replace("#", "\0"), text,
                      flags=re.M | re.S)

    def block(self, language):
        """The next block, which must be in this language."""
        if not self.blocks or self.blocks[0][1] != language:
            sys.exit(f"{self.where}: expected a block of {language or 'output'} next")
        return self.blocks.pop(0)[2].rstrip("\n")

    def file(self, language):
        """The next block and its file name, which is right before it: `name`:"""
        name = re.search(r"`([^`\n]+)`[^`]*:\s*\Z", self.blocks[0][0]) if self.blocks else None
        if not name:
            sys.exit(f"{self.where}: the next program has no file name")
        return name[1], self.block(language)

    def says(self, pattern):
        """What the sentence has in place of (...)."""
        found = re.search(pattern.replace("(...)", "([^`]+)"), self.text)
        if not found:
            sys.exit(f"{self.where}: expected the words {pattern!r}")
        return found[1]

    def end(self):
        if self.blocks:
            sys.exit(f"{self.where}: no step uses this block:\n{self.blocks[0][2]}")


class Script:
    def __init__(self):
        github = re.search(r'^repository = "(.+)/', (REPO / "Cargo.toml").read_text(), re.M)[1]
        self.parts = [PRELUDE.replace("@GITHUB@", github)]

    def start(self, title):
        self.parts.append(f'\necho; echo "=== {title}"\ncd "$(mktemp -d "$top/XXXXXX")"\nhere=$PWD')

    def run(self, commands):
        self.parts.append(f"echo {shlex.quote('$ ' + commands)}\n{commands}")

    def run_in(self, folder, commands):
        self.run(f"cd {shlex.quote(folder)}")
        self.run(commands)
        self.parts.append('cd "$here"')

    def save(self, name, text):
        quoted = shlex.quote(name)
        self.parts.append(f"echo 'write' {quoted}\ncat >{quoted} <<'END_OF_FILE'\n{text}\nEND_OF_FILE")

    def prints(self, expected, command):
        self.parts.append(f"prints {shlex.quote(expected)} {shlex.quote(command)}")

    def prints_and_waits(self, expected, command):
        self.parts.append(f"prints_and_waits {shlex.quote(expected)} {shlex.quote(command)}")

    def shows(self, words, command):
        self.parts.append(f"shows {shlex.quote(words)} {shlex.quote(command)}")

    def text(self):
        return "\n".join(self.parts) + '\n\necho; echo "The documentation is right."\n'


README, START, OTHERS = "README.md", "docs/GETTING_STARTED.md", "docs/BUILDING_CONSUMERS.md"
CONTAINERS = "docs/CONTAINERS.md"


def clone(script, file, heading):
    script.start(file)
    section = Section(file, heading)
    script.run(section.block("sh"))
    section.end()


def sender_and_receiver(script, section, language):
    """Two programs, and the commands that run them. Returns the commands before these."""
    for _ in range(2):
        script.save(*section.file(language))
    *before, sender, receiver = section.block("sh").splitlines()
    section.end()
    for command in before:
        script.run(command)
    # The other languages say that the output is the same as in Rust.
    rust = Section(START, "Rust")
    while rust.blocks[0][1]:
        rust.blocks.pop(0)
    script.prints(rust.says(r"The sender prints `(...)` and exits\."), sender)
    script.prints_and_waits(rust.block(""), receiver)


def reset_from_source(script):
    section = Section(START, "Reset")
    folder = section.says(r"`cargo run [^`]+`, in `(...)`")
    script.parts.append('cd "$here"')
    script.run_in(folder, section.says(r"from the source: `(...)`"))


def rust(script):
    clone(script, README, "Try it")
    section = Section(README, "Rust")
    script.run(section.block("sh"))
    script.save(section.says(r"Put this in `(...)`"), section.block("rust"))
    script.prints(section.says(r"It prints `(...)`"), section.says(r"and run `(...)`"))
    section.end()

    clone(script, START, "Get the source")
    section = Section(START, "Rust")
    script.run(section.block("sh"))
    output = section.blocks.pop()  # sender_and_receiver looks it up
    assert output[1] == ""
    sender_and_receiver(script, section, "rust")
    reset_from_source(script)


def python(script):
    clone(script, README, "Try it")
    section = Section(README, "Python")
    script.run(section.block("sh"))
    script.save(section.says(r"Put this in `(...)`"), section.block("python"))
    script.prints(section.says(r"It prints `(...)`"), section.says(r"and run `(...)`"))
    script.run(section.says(r"what is in shared memory \(`(...)`\)"))
    section.end()

    clone(script, START, "Get the source")
    section = Section(START, "Python")
    script.run(section.block("sh"))
    sender_and_receiver(script, section, "python")
    script.run(Section(START, "Reset").block("sh"))


def go(script):
    clone(script, START, "Get the source")
    section = Section(START, "Go")
    script.run_in(section.says(r"static library that you build first\. In `(...)`:"), section.block("sh"))
    script.run(section.block("sh"))
    sender_and_receiver(script, section, "go")

    # The README has one more program, and sends the reader to the steps above.
    section = Section(README, "Go")
    section.says(r"see \[Getting started\]\((docs/GETTING_STARTED\.md#go)\)")
    script.run("mkdir hello")
    script.save("hello/main.go", section.block("go"))
    script.prints(section.says(r"It prints `(...)`"), "go run ./hello")
    section.end()
    reset_from_source(script)


def c(script):
    clone(script, README, "Try it")
    section = Section(README, "C and other languages")
    folder = section.says(r"Run `cargo build --release` in `(...)`")
    script.run_in(folder, section.says(r"Run `(...)` in"))
    section.end()
    section = Section(OTHERS, "C")
    section.says(r"Run these from the (repository root)")
    script.run(f"cd {folder}")
    script.save(*section.file("c"))
    compile_it, run_it = section.block("sh").splitlines()
    script.run(compile_it)
    script.prints(section.says(r"It prints `(...)`"), run_it)
    section.end()
    reset_from_source(script)


def containers(script):
    """Needs Docker, and builds an image called myapp."""
    clone(script, START, "Get the source")
    script.parts.append("trap 'docker compose down -v; rm -rf \"$top\"' EXIT")
    section = Section(CONTAINERS, "Two containers that share a region")
    for language in ("dockerfile", "gitignore", "python", "python", "yaml"):
        script.save(*section.file(language))
    script.run(section.block("sh"))
    script.shows(section.says(r"receiver` shows `(...)`"), section.says(r"`(docker compose logs receiver)`"))
    section.end()

    section = Section(CONTAINERS, "When a container dies")
    kill, doctor = section.block("sh").splitlines()
    doctor = doctor.replace(" exec ", " exec -T ")  # no terminal here
    alone = section.says(r"It says `(...)`")
    script.shows("1 channel without problems", doctor)  # so each sees the other
    script.run(kill)
    script.shows(alone, doctor)
    script.run(section.block("sh"))
    # The new sender counts from 1 again.
    script.shows("2", "docker compose logs --no-log-prefix receiver | grep -cx 'got: job 1'")
    script.shows("1 channel without problems", doctor)
    section.end()

    # The mistakes, and what the table says that `dmxp doctor` says.
    section = Section(CONTAINERS, "When no messages arrive")
    script.shows(
        section.says(r"\| `(belongs to user)` \|"),
        "docker compose run --rm --no-deps -T --user 1001:1001 receiver dmxp doctor")
    script.run("docker run --rm -d --name alone --user 1000:1000 myapp python receiver.py")
    script.shows(section.says(r"\| `(...)` \| The containers don't share"), "docker exec alone dmxp doctor")
    script.shows(section.says(r"\| `(...)` \| The volume is not mounted"), "docker exec alone dmxp doctor")
    script.run("docker kill alone")
    script.run(section.block("sh"))
    section.end()


def main():
    guides = {guide.__name__: guide for guide in (rust, python, go, c, containers)}
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("guide", choices=guides)
    parser.add_argument("--print", action="store_true", help="print the script, don't run it")
    options = parser.parse_args()
    script = Script()
    guides[options.guide](script)
    if options.print:
        print(script.text(), end="")
        return 0
    env = {"DMXP_SOURCE": str(REPO.parent), "DMXP_REGION": f"follow-docs-{os.getpid()}", **os.environ}
    return subprocess.run(["bash", "-c", script.text()], env=env).returncode


if __name__ == "__main__":
    sys.exit(main())
