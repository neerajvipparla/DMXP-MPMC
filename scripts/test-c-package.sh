#!/usr/bin/env bash
# Unpack a C package in a temporary folder, then compile and run the C example of
# docs/BUILDING_CONSUMERS.md against the shared and against the static library:
#   scripts/test-c-package.sh ARCHIVE
# The example uses shared memory, in the region DMXP_REGION (default: c-package-test).
# CC may name the compiler, with flags.
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd -P)
archive=$(cd "$(dirname "$1")" && pwd -P)/$(basename "$1")
export DMXP_REGION=${DMXP_REGION:-c-package-test}
cc=${CC:-cc}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"

tar -xzf "$archive"
folder=$(basename "$archive" .tar.gz)
export PKG_CONFIG_PATH=$work/$folder/lib/pkgconfig
awk '/^```c$/ {on = 1; next} on && /^```$/ {exit} on' \
    "$repo/docs/BUILDING_CONSUMERS.md" >main.c
[ -s main.c ] || { echo "no C example in docs/BUILDING_CONSUMERS.md" >&2; exit 1; }

run() {
    local output
    output=$("./$1")
    [ "$output" = hello ] || { echo "$1 printed '$output', not 'hello'" >&2; exit 1; }
    echo "$1: ok"
}

# The commands of the package's README.
$cc main.c $(pkg-config --cflags --libs dmxp) -o shared
$cc main.c $(pkg-config --cflags dmxp) \
    "$(pkg-config --variable=libdir dmxp)"/lib*.a \
    $(pkg-config --variable=static_libs dmxp) -o static
run shared
# Without the package, the static program must still run.
rm -rf "$folder"
run static
