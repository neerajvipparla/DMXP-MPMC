#!/usr/bin/env python3
"""Write the licences of the software that is compiled into the DMXP library.

    scripts/third-party-licenses.py [--target RUST_TARGET] [--libunwind] [OUTPUT_FILE]

Covers the crates that `cargo metadata` lists as linked into the library for the target (not
those used only for tests, builds or macros), and Rust's standard library. --libunwind adds LLVM's
unwinder, which is part of the Go libraries for musl.

The texts come from the crates in cargo's registry and from the Rust toolchain. Fails if one is
missing. Needs cargo and a Rust toolchain installed with rustup.
"""

import argparse
import json
import re
import subprocess
import sys
from html.parser import HTMLParser
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
LINE = "=" * 80
LICENCE_FILE = re.compile(r"(un)?licen[cs]e|copying|copyright|notice", re.I)


def run(*command):
    return subprocess.run(command, cwd=REPO, check=True, stdout=subprocess.PIPE, text=True).stdout


class Texts:
    """Licence texts, each kept once and referred to by number."""

    def __init__(self):
        self.numbers = {}
        self.texts = []

    def add(self, text, source):
        text = "\n".join(line.rstrip() for line in text.strip("\n").splitlines())
        words = " ".join(text.split())
        if not words:
            sys.exit(f"{source} is empty")
        if words not in self.numbers:
            self.texts.append(text)
            self.numbers[words] = len(self.texts)
        return f"text {self.numbers[words]}"


def linked_crates(target):
    """The packages that the library is linked with, without DMXP itself."""
    meta = json.loads(run("cargo", "metadata", "--locked", "--format-version", "1",
                          "--filter-platform", target))
    packages = {package["id"]: package for package in meta["packages"]}
    nodes = {node["id"]: node for node in meta["resolve"]["nodes"]}

    def is_macro(package):
        return any("proc-macro" in kind for kind in
                   (target["kind"] for target in packages[package]["targets"]))

    root = next(package["id"] for package in meta["packages"]
                if Path(package["manifest_path"]) == REPO / "Cargo.toml")
    found, left = {root}, [root]
    while left:
        for dependency in nodes[left.pop()]["deps"]:
            package = dependency["pkg"]
            normal = any(kind["kind"] is None for kind in dependency["dep_kinds"])
            if normal and package not in found and not is_macro(package):
                found.add(package)
                left.append(package)
    return sorted((packages[package] for package in found - {root}),
                  key=lambda package: (package["name"], package["version"]))


def crate_notice(package, texts):
    folder = Path(package["manifest_path"]).parent
    files = {path for path in folder.iterdir() if path.is_file() and LICENCE_FILE.match(path.name)}
    if package["license_file"]:
        files.add(folder / package["license_file"])
    title = f"{package['name']} {package['version']}"
    if not any(re.match("(un)?licen[cs]e|copying", path.name, re.I) for path in files):
        sys.exit(f"{title}: no licence file in {folder}")
    lines = [title, f"    Licence: {package['license'] or 'see the text'}"]
    if package["repository"]:
        lines.append(f"    Source:  {package['repository']}")
    lines += [f"    {path.name}: {texts.add(path.read_text(errors='replace'), path)}"
              for path in sorted(files)]
    return "\n".join(lines)


class RustNotice(HTMLParser):
    """The text of Rust's own notice, with each licence text (<pre>) replaced by its number."""

    def __init__(self, texts):
        super().__init__()
        self.texts, self.out, self.pre, self.skip = texts, [], None, False

    def handle_starttag(self, tag, attrs):
        if tag == "pre":
            self.pre = []
        elif tag in ("title", "style", "script"):
            self.skip = True
        elif tag in ("p", "div", "li", "h1", "h2", "h3", "h4", "details", "summary", "br"):
            self.out.append("\n")

    def handle_endtag(self, tag):
        if tag == "pre":
            self.out.append(" " + self.texts.add("".join(self.pre), "a text in Rust's notice"))
            self.pre = None
        elif tag in ("title", "style", "script"):
            self.skip = False

    def handle_data(self, data):
        if self.pre is not None:
            self.pre.append(data)
        elif not self.skip:
            # Keep the lines of a paragraph together.
            self.out.append(re.sub(r"\s+", " ", data))

    def result(self):
        lines = (" ".join(line.split()) for line in "".join(self.out).splitlines())
        return "\n".join("    " + line for line in lines if line)


def rust_documents():
    folder = Path(run("rustc", "--print", "sysroot").strip(), "share/doc/rust")
    if not (folder / "COPYRIGHT-library.html").exists():
        sys.exit(f"{folder} has no COPYRIGHT-library.html: install Rust with rustup")
    return folder


def spdx_texts(expression, folder, texts):
    """The texts for the names in an expression such as `MIT OR Apache-2.0`."""
    lines = []
    for name in sorted(set(re.findall(r"[\w.-]+", expression)) - {"AND", "OR", "WITH"}):
        path = folder / "licenses" / f"{name}.txt"
        if not path.exists():
            sys.exit(f"{path} is missing")
        lines.append(f"    {name}: {texts.add(path.read_text(), path)}")
    return lines


def rust_notice(texts):
    folder = rust_documents()
    html = (folder / "COPYRIGHT-library.html").read_text()
    # Its own files come with the name of their licence only.
    own = html[:html.index("Out-of-tree dependencies</h2>")]
    names = " ".join(re.findall(r"<b>License:</b>\s*([^<]+)", own))
    if "Apache-2.0" not in names:
        sys.exit("COPYRIGHT-library.html does not have the expected form")
    notice = RustNotice(texts)
    notice.feed(html)
    version = run("rustc", "--version").strip()
    return "\n".join([f"The Rust standard library ({version})",
                      *spdx_texts(names, folder, texts), notice.result()])


def libunwind_notice(texts):
    folder = rust_documents()
    html = (folder / "COPYRIGHT.html").read_text()
    entry = re.search(r"<code>src/llvm-project</code>(.*?)</div>", html, re.S)
    if not entry:
        sys.exit("COPYRIGHT.html has no entry for src/llvm-project")
    fields = re.findall(r"<b>(License|Copyright):</b>\s*([^<]+)", entry[1])
    licence = next(value for name, value in fields if name == "License").strip()
    lines = ["LLVM libunwind, as shipped with Rust", f"    Licence: {licence}"]
    lines += [f"    Copyright: {' '.join(value.split())}" for name, value in fields
              if name == "Copyright"]
    return "\n".join(lines + spdx_texts(licence, folder, texts))


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--target", help="default: this machine")
    parser.add_argument("--libunwind", action="store_true")
    parser.add_argument("output", nargs="?", type=Path)
    options = parser.parse_args()
    target = options.target or re.search("^host: (.*)$", run("rustc", "-vV"), re.M)[1]

    texts = Texts()
    notices = [crate_notice(package, texts) for package in linked_crates(target)]
    if options.libunwind:
        notices.append(libunwind_notice(texts))
    notices.append(rust_notice(texts))
    parts = [
        f"The DMXP library for {target} contains the software below. Each licence text is at the end\n"
        "of this file, under its number. DMXP itself is under MIT or Apache-2.0, at your choice.",
        *notices,
        *(f"{LINE}\nText {number}\n{LINE}\n\n{text}" for number, text in enumerate(texts.texts, 1)),
    ]
    result = "\n\n".join(parts) + "\n"
    if options.output:
        options.output.write_text(result, encoding="utf-8")
    else:
        sys.stdout.buffer.write(result.encode())


if __name__ == "__main__":
    main()
