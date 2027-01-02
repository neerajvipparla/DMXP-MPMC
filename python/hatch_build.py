"""Build the Rust library with cargo and put it in the wheel.

The package loads it through ctypes, so one wheel per platform serves every Python 3.
Works from a checkout of the repository only, so there is no sdist.
"""

import json
import os
import platform
import subprocess
import sys
from pathlib import Path

from hatchling.builders.hooks.plugin.interface import BuildHookInterface


class CustomBuildHook(BuildHookInterface):
    def initialize(self, version, build_data):
        if version == "editable":
            return  # the package finds the library in target/
        repo = Path(self.root).parent
        manifest = repo / "Cargo.toml"
        if not manifest.exists():
            raise RuntimeError(
                f"{manifest} not found: build dmxp from a checkout of its repository, "
                "with pip 21.3 or later (older ones copy this folder elsewhere first)"
            )

        env = dict(os.environ)
        # The library's name comes from cargo.
        metadata = subprocess.run(
            ["cargo", "metadata", "--no-deps", "--format-version", "1",
             "--manifest-path", str(manifest)],
            env=env, check=True, stdout=subprocess.PIPE).stdout
        library = next(
            target["name"].replace("-", "_")
            for package in json.loads(metadata)["packages"]
            for target in package["targets"]
            if "cdylib" in target["crate_types"])

        # CARGO_BUILD_TARGET builds for another processor, which the tag must name.
        target = env.get("CARGO_BUILD_TARGET") or next(
            line.split()[1]
            for line in subprocess.run(
                ["rustc", "-vV"], env=env, check=True, stdout=subprocess.PIPE, text=True
            ).stdout.splitlines()
            if line.startswith("host:"))
        machine = platform.machine()
        if env.get("CARGO_BUILD_TARGET"):
            machine = target.split("-")[0]
            if sys.platform == "darwin" and machine == "aarch64":
                machine = "arm64"
        if "musl" in target:
            # A static C runtime, the default for musl, rules out a shared library.
            flag = "target-feature=-crt-static"
            if "CARGO_ENCODED_RUSTFLAGS" in env:
                env["CARGO_ENCODED_RUSTFLAGS"] += f"\x1f-C\x1f{flag}"
            else:
                env["RUSTFLAGS"] = f"{env.get('RUSTFLAGS', '')} -C {flag}".strip()
        link = []
        if sys.platform == "darwin":
            oldest = env.setdefault("MACOSX_DEPLOYMENT_TARGET", "11.0")
            tag = f"macosx_{oldest.replace('.', '_')}_{machine}"
            # The default install name is the absolute path of the build directory.
            link = ["--", "-C", f"link-arg=-Wl,-install_name,@rpath/lib{library}.dylib"]
        elif sys.platform.startswith("linux"):
            # `auditwheel repair` turns this into manylinux or musllinux.
            tag = f"linux_{machine}"
        else:
            raise RuntimeError("dmxp supports Linux and macOS only")

        command = ["cargo", "rustc", "--release", "--lib", "--crate-type", "cdylib",
                   "--manifest-path", str(manifest),
                   "--message-format", "json-render-diagnostics", *link]
        output = subprocess.run(command, env=env, check=True, stdout=subprocess.PIPE).stdout
        built = [
            name
            for message in map(json.loads, output.splitlines())
            if message.get("reason") == "compiler-artifact"
            and message["target"]["name"].replace("-", "_") == library
            for name in message["filenames"]
            if name.endswith((".so", ".dylib"))
        ]
        if not built:
            raise RuntimeError(f"cargo did not produce the {library} library")

        build_data["pure_python"] = False
        build_data["tag"] = f"py3-none-{tag}"
        build_data["force_include"][built[-1]] = f"dmxp/{Path(built[-1]).name}"
        # The licence files sit above this project, where `license-files` can't reach.
        for licence in repo.glob("LICENSE*"):
            self.include_licence(build_data, licence)

        # The licences of what is compiled into the library. A wheel for others must have them
        # (CI sets DMXP_REQUIRE_LICENSES). Without them one can still build for oneself, such as
        # with a Rust that was not installed with rustup.
        licences = Path(built[-1]).parent / "THIRD-PARTY-LICENSES"
        command = [sys.executable, str(repo / "scripts" / "third-party-licenses.py"),
                   "--target", target, str(licences)]
        if subprocess.run(command, env=env).returncode == 0:
            self.include_licence(build_data, licences)
        elif env.get("DMXP_REQUIRE_LICENSES"):
            raise RuntimeError("can't collect the licences of the software in the library")
        else:
            self.app.display_warning("This wheel lacks third-party licences. Don't distribute it.")

    def include_licence(self, build_data, path):
        folder = f"dmxp-{self.metadata.version}.dist-info/licenses"
        build_data["force_include"][str(path)] = f"{folder}/{path.name}"
