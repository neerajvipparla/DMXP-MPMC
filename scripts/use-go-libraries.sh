#!/usr/bin/env bash
# Make a copy of the Go package use the released libraries, not those of a checkout:
#   scripts/use-go-libraries.sh GO_FOLDER VERSION
# This is the change that a release of the Go package needs. It replaces
# internal/capi/link.go by a file for each platform that imports its library, and requires
# VERSION (such as v0.1.0) of the module that holds them. Needs go.
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd -P)
. "$repo/scripts/go-platforms.sh"
folder=$(cd "$1" && pwd -P)
version=$2

rm "$folder/internal/capi/link.go"
for target in $go_targets; do
    go_platform "$target"
    cat >"$folder/internal/capi/link_$go_folder.go" <<GO
//go:build $go_constraint

package capi

import _ "$go_libraries/$go_folder"
GO
done
# A Go module contains only its own folder.
cp "$repo/LICENSE-APACHE" "$repo/LICENSE-MIT" "$folder/"
(cd "$folder" && go mod edit -require "$go_libraries@$version")
