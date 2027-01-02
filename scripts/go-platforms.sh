# Sourced. The names of the Go modules, and the platforms that have a compiled library.
# shellcheck shell=bash

go_package=github.com/neerajvipparla/DMXP-MPMC/go
# The module that holds the compiled libraries. Not created yet.
go_libraries=${DMXP_GO_LIBRARIES:-github.com/neerajvipparla/DMXP-go-libraries}

go_targets="aarch64-apple-darwin x86_64-apple-darwin
    x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu
    x86_64-unknown-linux-musl aarch64-unknown-linux-musl"

# go_platform RUST_TARGET: sets $go_folder, the folder and package name of its library, and
# $go_constraint, when Go should use it. Go can't tell musl from glibc, so Alpine users build
# with `-tags musl`.
go_platform() {
    case $1 in
        aarch64-apple-darwin) go_folder=darwin_arm64 go_constraint='darwin && arm64' ;;
        x86_64-apple-darwin) go_folder=darwin_amd64 go_constraint='darwin && amd64' ;;
        x86_64-unknown-linux-gnu) go_folder=linux_amd64 go_constraint='linux && amd64 && !musl' ;;
        aarch64-unknown-linux-gnu) go_folder=linux_arm64 go_constraint='linux && arm64 && !musl' ;;
        x86_64-unknown-linux-musl) go_folder=linux_amd64_musl go_constraint='linux && amd64 && musl' ;;
        aarch64-unknown-linux-musl) go_folder=linux_arm64_musl go_constraint='linux && arm64 && musl' ;;
        *) echo "no Go platform for $1" >&2; exit 1 ;;
    esac
}
