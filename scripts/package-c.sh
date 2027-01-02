#!/usr/bin/env bash
# Build the C package for this platform:
#   scripts/package-c.sh [OUTPUT_DIR]        (default: dist)
# writes OUTPUT_DIR/dmxp-c-<version>-<target>.tar.gz with the header, the shared and the
# static library, a pkg-config file, the licences and a README. Set CARGO_BUILD_TARGET to
# build for another target. Needs cargo, python3 and a C toolchain.
set -euo pipefail

# Sets $repo, $work, $name, $version, $target.
. "$(dirname "$0")/release-build.sh"
mkdir -p "${1:-$repo/dist}"
out=$(cd "${1:-$repo/dist}" && pwd -P)
cd "$repo"

case $target in
    *-apple-darwin)
        shared=lib$name.dylib
        # The default install name is the absolute path of the build directory.
        soname="-Wl,-install_name,@rpath/$shared" ;;
    *)
        shared=lib$name.so
        soname="-Wl,-soname,$shared" ;;
esac
export CARGO_PROFILE_RELEASE_STRIP=debuginfo
build_library cdylib,staticlib "$soname"

folder=dmxp-c-$version-$target
stage=$work/$folder
mkdir -p "$stage/include" "$stage/lib/pkgconfig"
for file in "$shared" "lib$name.a"; do built_file "$file" "$stage/lib"; done
cp include/dmxp.h "$stage/include/"
cp LICENSE-APACHE LICENSE-MIT "$stage/"
scripts/third-party-licenses.py --target "$target" "$stage/THIRD-PARTY-LICENSES"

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

Licensed under MIT or Apache-2.0, at your choice. The library contains other software, whose
licences are in THIRD-PARTY-LICENSES: ship that file with a program that contains the library.
README

refuse_local_paths "$stage"

tar -czf "$out/$folder.tar.gz" -C "$work" "$folder"
echo "$out/$folder.tar.gz"
