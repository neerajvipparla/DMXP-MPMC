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
        machine = platform.machine()
        link = []
        if sys.platform == "darwin":
            target = env.setdefault("MACOSX_DEPLOYMENT_TARGET", "11.0")
            tag = f"macosx_{target.replace('.', '_')}_{machine}"
            # The default install name is the absolute path of the build directory.
            link = ["--", "-C", "link-arg=-Wl,-install_name,@rpath/libdmxp_mpmc.dylib"]
        elif sys.platform.startswith("linux"):
            tag = f"linux_{machine}"  # `auditwheel repair` turns this into manylinux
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
            and message["target"]["name"] == "dmxp_mpmc"
            for name in message["filenames"]
            if name.endswith((".so", ".dylib"))
        ]
        if not built:
            raise RuntimeError("cargo did not produce the dmxp_mpmc library")

        build_data["pure_python"] = False
        build_data["tag"] = f"py3-none-{tag}"
        build_data["force_include"][built[-1]] = f"dmxp/{Path(built[-1]).name}"
        # The licence files sit above this project, where `license-files` can't reach.
        for licence in repo.glob("LICENSE*"):
            info = f"dmxp-{self.metadata.version}.dist-info"
            build_data["force_include"][str(licence)] = f"{info}/licenses/{licence.name}"
