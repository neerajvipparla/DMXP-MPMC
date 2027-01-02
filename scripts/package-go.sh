#!/usr/bin/env bash
# Build the small static library for Go programs, for this platform:
#   scripts/package-go.sh [OUTPUT_DIR]       (default: dist/go-libraries)
# OUTPUT_DIR becomes the Go module that holds the libraries. Each run adds one folder, such as
# linux_arm64, with libdmxp.a, a Go file with its linker flags, and the licences of what is
# compiled into it. Runs for other platforms, or their output copied together, complete the
# module. Set CARGO_BUILD_TARGET to build for another target.
#
# libdmxp.a is one object file that exports only the functions of dmxp.h, without debug
# information and LLVM bitcode. So it is small, and doesn't clash with another Rust library in
# the same program.
#
# Needs cargo, python3, ar and nm. For a macOS target also Xcode's tools. Linux targets are
# linked with the linker that comes with Rust; on a Mac, set AR to GNU's or LLVM's ar for them.
set -euo pipefail

. "$(dirname "$0")/release-build.sh"
. "$(dirname "$0")/go-platforms.sh"
mkdir -p "${1:-$repo/dist/go-libraries}"
out=$(cd "${1:-$repo/dist/go-libraries}" && pwd -P)
go_platform "$target"

build_library staticlib
built_file "lib$name.a" "$work/large.a"

sed -nE 's/^[A-Za-z].*[^a-z_](dmxp_[a-z_]+)\(.*/\1/p' "$repo/include/dmxp.h" | sort -u >"$work/functions"
[ -s "$work/functions" ] || { echo "no functions found in include/dmxp.h" >&2; exit 1; }

object=$work/dmxp.o
tools=$sysroot/lib/rustlib/$(rustc -vV | sed -n 's/^host: //p')/bin
licence_options=
case $target in
    *-apple-darwin)
        arch=${target%%-*}
        [ "$arch" = aarch64 ] && arch=arm64
        prefix=_
        sed 's/^/_/' "$work/functions" >"$work/symbols"
        # Rust's own libraries contain bitcode. Xcode may be too old to read it, and some versions
        # of its linker would keep it.
        "$tools/rust-objcopy" --remove-section=__LLVM,__bitcode --remove-section=__LLVM,__cmdline \
            "$work/large.a"
        # shellcheck disable=SC2046
        xcrun ld -r -arch "$arch" \
            -platform_version macos "$MACOSX_DEPLOYMENT_TARGET" "$MACOSX_DEPLOYMENT_TARGET" \
            $(sed 's/^/-u /' "$work/symbols") "$work/large.a" -o "$object"
        cp "$object" "$work/linked.o"
        # Hide the rest.
        xcrun nmedit -s "$work/symbols" "$object"
        cp "$object" "$work/hidden.o"
        # Only debug information: with -x, the strip of Xcode 26.6 also removes
        # rust_eh_personality, although the unwinding tables refer to it.
        xcrun strip -S "$object"
        # Everything needed is in libSystem, which every program is linked with.
        ldflags= ;;
    *)
        prefix=
        inputs=("$work/large.a")
        ldflags=$static_libs
        if [[ $target = *-musl ]]; then
            # Alpine has no unwinder unless GCC's libgcc is installed, so Rust's goes in.
            licence_options=--libunwind
            inputs+=("$sysroot/lib/rustlib/$target/lib/self-contained/libunwind.a")
            ldflags=
        fi
        # Without --force-group-allocation, a second Rust library in the program could make the
        # linker drop sections that this one needs.
        # shellcheck disable=SC2046
        "$tools/rust-lld" -flavor gnu -r --gc-sections --force-group-allocation \
            $(sed 's/^/-u /' "$work/functions") "${inputs[@]}" -o "$object"
        "$tools/rust-objcopy" --keep-global-symbols="$work/functions" --strip-debug --discard-all \
            --remove-section=.llvmbc --remove-section=.llvmcmd "$object" ;;
esac

# Exactly the functions of dmxp.h, or a program could fail to link, or clash.
nm -g --defined-only "$object" | awk 'NF {print $NF}' | sed "s/^$prefix//" | sort >"$work/exported"
if ! diff "$work/functions" "$work/exported" >&2; then
    echo "the library should export the functions on the left, but has those on the right" >&2
    exit 1
fi

# What is missing would show up only when a program is linked.
if nm -u "$object" | grep -iE "rust|dmxp"; then
    echo "the library lacks the functions above" >&2
    for step in large.a linked.o hidden.o; do
        [ -f "$work/$step" ] || continue
        echo "$step:" >&2
        nm "$work/$step" 2>/dev/null | grep " _*rust_eh_personality$" | sort | uniq -c >&2 || true
    done
    exit 1
fi

folder=$out/$go_folder
rm -rf "$folder"
mkdir -p "$folder"
ZERO_AR_DATE=1 ${AR:-ar} rcs "$folder/libdmxp.a" "$object"
# The ar of macOS leaves out a Linux object, with no more than a warning.
if [ "$(wc -c <"$folder/libdmxp.a")" -lt "$(wc -c <"$object")" ]; then
    echo "${AR:-ar} can't make an archive for $target: set AR to one that can" >&2
    exit 1
fi
{
    echo "//go:build $go_constraint"
    echo
    echo "// Package $go_folder holds the compiled DMXP library for one platform. The package"
    echo "// $go_package imports it; don't import it yourself."
    echo "package $go_folder"
    echo
    echo "// #cgo LDFLAGS: \${SRCDIR}/libdmxp.a${ldflags:+ $ldflags}"
    echo 'import "C"'
} >"$folder/library.go"

"$repo/scripts/third-party-licenses.py" --target "$target" $licence_options "$folder/THIRD-PARTY-LICENSES"
cp "$repo/LICENSE-APACHE" "$repo/LICENSE-MIT" "$out/"
printf 'module %s\n\ngo %s\n' "$go_libraries" \
    "$(sed -n 's/^go //p' "$repo/go/go.mod")" >"$out/go.mod"
cat >"$out/README.md" <<README
# DMXP libraries for Go

Compiled libraries for the Go package [$go_package](https://$go_package).
Use that package; it fetches this module by itself.

Built by the \`Go libraries\` workflow of DMXP $version with \`scripts/package-go.sh\`.
Licensed under MIT or Apache-2.0, at your choice. Each library contains other software, whose
licences are in the file THIRD-PARTY-LICENSES next to it: ship that file with your program.
README

refuse_local_paths "$out"
printf '%s: %s bytes, %s compressed\n' "$folder" "$(wc -c <"$folder/libdmxp.a" | tr -d ' ')" \
    "$(gzip -9 -c "$folder/libdmxp.a" | wc -c | tr -d ' ')"
