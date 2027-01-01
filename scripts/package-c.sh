#!/usr/bin/env bash
# Build the C package for this platform:
#   scripts/package-c.sh [OUTPUT_DIR]        (default: dist)
# writes OUTPUT_DIR/dmxp-c-<version>-<target>.tar.gz with the header, the shared and the
# static library, a pkg-config file, the licences and a README. Set CARGO_BUILD_TARGET to
# build for another target. Needs cargo, python3 and a C toolchain.
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd -P)
mkdir -p "${1:-$repo/dist}"
out=$(cd "${1:-$repo/dist}" && pwd -P)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$repo"

# The library's name and version come from cargo, so they are written nowhere here.
cargo metadata --no-deps --format-version 1 >"$work/metadata.json"
read -r name version target_dir <<<"$(python3 -c '
import json, sys
meta = json.load(open(sys.argv[1]))
for package in meta["packages"]:
    for target in package["targets"]:
        if "cdylib" in target["crate_types"]:
            print(target["name"].replace("-", "_"), package["version"], meta["target_directory"])
' "$work/metadata.json")"
target=${CARGO_BUILD_TARGET:-$(rustc -vV | sed -n 's/^host: //p')}

case $target in
    *-apple-darwin)
        export MACOSX_DEPLOYMENT_TARGET=${MACOSX_DEPLOYMENT_TARGET:-11.0}
        shared=lib$name.dylib
        # The default install name is the absolute path of the build directory.
        soname="-Wl,-install_name,@rpath/$shared" ;;
    *-linux-*)
        shared=lib$name.so
        soname="-Wl,-soname,$shared" ;;
    *) echo "unsupported target: $target" >&2; exit 1 ;;
esac

# Keep the paths of this machine out of the libraries. A later rule wins.
parent=$(dirname "$repo")
cargo_home=${CARGO_HOME:-$HOME/.cargo}
sysroot=$(rustc --print sysroot)
flags=${CARGO_ENCODED_RUSTFLAGS:-}
if [ -z "$flags" ]; then
    for flag in ${RUSTFLAGS:-}; do flags+=${flags:+$'\x1f'}$flag; done
fi
for map in "$parent=/src" "$cargo_home=/cargo" "$sysroot=/rust" "$target_dir=/target"; do
    flags+=${flags:+$'\x1f'}--remap-path-prefix=$map
done
export CARGO_ENCODED_RUSTFLAGS=$flags
export CARGO_PROFILE_RELEASE_STRIP=debuginfo

if ! cargo rustc --release --locked --lib --crate-type cdylib,staticlib \
    --message-format json-render-diagnostics -- \
    -C "link-arg=$soname" --print native-static-libs \
    >"$work/build.json" 2>"$work/build.log"; then
    cat "$work/build.log" >&2
    exit 1
fi
cat "$work/build.log" >&2
# What a program that links the static library must link too.
static_libs=$(sed -n 's/^.*native-static-libs: //p' "$work/build.log" | tail -1)
[ -n "$static_libs" ] || { echo "rustc did not list the static libraries" >&2; exit 1; }

folder=dmxp-c-$version-$target
stage=$work/$folder
mkdir -p "$stage/include" "$stage/lib/pkgconfig"
python3 -c '
import json, shutil, sys
log, name, lib, wanted = sys.argv[1:]
files = [f for line in open(log) for m in [json.loads(line)]
         if m.get("reason") == "compiler-artifact" and m["target"]["name"].replace("-", "_") == name
         for f in m["filenames"]]
for file_name in wanted.split():
    found = [f for f in files if f.rsplit("/", 1)[-1] == file_name]
    if not found:
        sys.exit("cargo did not produce " + file_name)
    shutil.copy(found[-1], lib)
' "$work/build.json" "$name" "$stage/lib" "$shared lib$name.a"
cp include/dmxp.h "$stage/include/"
cp LICENSE-APACHE LICENSE-MIT "$stage/"

# ${pcfiledir} is where this file is, so the folder can be unpacked anywhere.
cat >"$stage/lib/pkgconfig/dmxp.pc" <<PC
prefix=\${pcfiledir}/../..
libdir=\${prefix}/lib
includedir=\${prefix}/include
static_libs=$static_libs

Name: dmxp
Description: Shared-memory message queue for processes on one machine
Version: $version
Cflags: -I\${includedir}
Libs: -L\${libdir} -Wl,-rpath,\${libdir} -l$name
Libs.private: \${static_libs}
PC

cat >"$stage/README.md" <<README
# DMXP $version for C and C++ ($target)

Message queue in shared memory, for processes on one machine. The interface is
\`include/dmxp.h\`.

Unpack anywhere, then tell pkg-config where you put it:

    export PKG_CONFIG_PATH="/where/you/unpacked/$folder/lib/pkgconfig"

Shared library (the program looks for it in the folder you unpacked):

    cc main.c \$(pkg-config --cflags --libs dmxp) -o main

Static library (the program needs no DMXP file when it runs):

    cc main.c \$(pkg-config --cflags dmxp) \\
        "\$(pkg-config --variable=libdir dmxp)/lib$name.a" \\
        \$(pkg-config --variable=static_libs dmxp) -o main

Without pkg-config:

    cc main.c -Iinclude -Llib -l$name -Wl,-rpath,"\$PWD/lib" -o main

Licensed under MIT or Apache-2.0, at your choice.
README

for path in "$parent/" "$cargo_home/" "$sysroot/" "$target_dir/"; do
    if grep -rlaF -- "$path" "$stage"; then
        echo "the files above contain the local path $path" >&2
        exit 1
    fi
done

tar -czf "$out/$folder.tar.gz" -C "$work" "$folder"
echo "$out/$folder.tar.gz"
