# Sourced by the scripts that build something to give to others. Sets $repo, $work (deleted at
# exit), $name and $version of the library, $target and $target_dir, and the settings that keep
# the paths of this machine out of the result. Needs cargo and python3.
# shellcheck shell=bash

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# The library's name and version come from cargo, so they are written nowhere here.
cargo metadata --no-deps --format-version 1 --manifest-path "$repo/Cargo.toml" >"$work/metadata.json"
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
    *-apple-darwin) export MACOSX_DEPLOYMENT_TARGET=${MACOSX_DEPLOYMENT_TARGET:-11.0} ;;
    *-linux-*) ;;
    *) echo "unsupported target: $target" >&2; exit 1 ;;
esac

# A later rule wins.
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

# build_library CRATE_TYPES LINK_ARG...: builds the release library. Leaves cargo's messages
# in $work/build.json, and what a program that links the static library must link too in
# $static_libs.
build_library() {
    local types=$1 arg args=()
    shift
    for arg in "$@"; do args+=(-C "link-arg=$arg"); done
    if ! (cd "$repo" && cargo rustc --release --locked --lib --crate-type "$types" \
        --message-format json-render-diagnostics -- \
        ${args[@]+"${args[@]}"} --print native-static-libs) \
        >"$work/build.json" 2>"$work/build.log"; then
        cat "$work/build.log" >&2
        exit 1
    fi
    cat "$work/build.log" >&2
    static_libs=$(sed -n 's/^.*native-static-libs: //p' "$work/build.log" | tail -1)
    [ -n "$static_libs" ] || { echo "rustc did not list the static libraries" >&2; exit 1; }
}

# built_file FILE_NAME DESTINATION: copies a file that build_library made.
built_file() {
    python3 -c '
import json, shutil, sys
log, name, wanted, destination = sys.argv[1:]
found = [f for line in open(log) for m in [json.loads(line)]
         if m.get("reason") == "compiler-artifact" and m["target"]["name"].replace("-", "_") == name
         for f in m["filenames"] if f.rsplit("/", 1)[-1] == wanted]
if not found:
    sys.exit("cargo did not produce " + wanted)
shutil.copy(found[-1], destination)
' "$work/build.json" "$name" "$1" "$2"
}

# Fails if anything in the folder names a folder of this machine.
refuse_local_paths() {
    local path
    for path in "$parent/" "$cargo_home/" "$sysroot/" "$target_dir/"; do
        if grep -rlaF -- "$path" "$1"; then
            echo "the files above contain the local path $path" >&2
            exit 1
        fi
    done
}
