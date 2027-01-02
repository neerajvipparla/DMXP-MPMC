#!/usr/bin/env bash
# Prove that a Go program gets the library from the output of scripts/package-go.sh, the way it
# will after a release, and without this checkout:
#   scripts/test-go-package.sh LIBRARIES_FOLDER
# Publishes both Go modules to a module proxy in a temporary folder. In an empty module it then
# runs `go get` and the example of go/README.md, and the tests of the Go package.
# Uses shared memory, in the region DMXP_REGION (default: go-package-test).
# Needs go, python3 and a C compiler.
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd -P)
libraries=$(cd "$1" && pwd -P)
. "$repo/scripts/go-platforms.sh"
export DMXP_REGION=${DMXP_REGION:-go-package-test}
version=v0.0.1
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

export GOPROXY=file://$work/proxy GOSUMDB=off GOTOOLCHAIN=local GOWORK=off CGO_ENABLED=1
export GOMODCACHE=$work/modules GOFLAGS=-modcacherw
if [ -e /etc/alpine-release ]; then GOFLAGS+=" -tags=musl"; fi

cp -R "$repo/go" "$work/go"
"$repo/scripts/use-go-libraries.sh" "$work/go" "$version"

# https://go.dev/ref/mod#goproxy-protocol
python3 - "$work/proxy" "$version" "$go_package" "$work/go" "$go_libraries" "$libraries" <<'PY'
import pathlib, re, shutil, sys, zipfile
proxy, version, *modules = sys.argv[1:]
for module, folder in zip(modules[::2], map(pathlib.Path, modules[1::2])):
    escaped = re.sub("[A-Z]", lambda capital: "!" + capital[0].lower(), module)
    target = pathlib.Path(proxy, escaped, "@v")
    target.mkdir(parents=True)
    (target / "list").write_text(version + "\n")
    (target / (version + ".info")).write_text('{"Version": "%s"}' % version)
    shutil.copy(folder / "go.mod", target / (version + ".mod"))
    with zipfile.ZipFile(target / (version + ".zip"), "w", zipfile.ZIP_DEFLATED) as archive:
        for path in sorted(folder.rglob("*")):
            if path.is_file():
                archive.write(path, f"{module}@{version}/{path.relative_to(folder)}")
    size = (target / (version + ".zip")).stat().st_size
    print(f"{module}: {size:,} bytes to download")
PY

mkdir "$work/hello"
cd "$work/hello"
awk '/^```go$/ {on = 1; next} on && /^```$/ {exit} on' "$repo/go/README.md" >main.go
[ -s main.go ] || { echo "no Go example in go/README.md" >&2; exit 1; }
go mod init hello
go get "$go_package@$version"
go build -o hello .

# The program must need none of this any more.
mv "$work/modules" "$work/away"
output=$(./hello)
[ "$output" = hello ] || { echo "the program printed '$output', not 'hello'" >&2; exit 1; }
echo "hello: ok, $(wc -c <hello | tr -d ' ') bytes"
mv "$work/away" "$work/modules"

go vet "$go_package/..."
go test "$go_package/..."
