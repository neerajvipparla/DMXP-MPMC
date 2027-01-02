# Releasing

Two crates, a Python package, C archives and a Go package. The crates go in this order: `stable-fragmented-buffer` first, then `dmxp`, which depends on it.
A published version can be yanked but never replaced or removed, so do the checks first.

Run these from the folder that holds both repositories side by side.

## 1. Before publishing

Both repositories are public at the URLs in their `Cargo.toml`, the release commits are on `main`, CI is
green, and `git status` is clean in both.

Set the release date in both `CHANGELOG.md` files (replace `unreleased`) and commit.

Put the registry install commands into both repositories' `README.md`: `cargo add dmxp` and
`pip install dmxp` here, `cargo add stable-fragmented-buffer` there. Do the same in
`python/README.md` (the PyPI page), `go/README.md`, `docs/GETTING_STARTED.md`, `docs/CONTAINERS.md` and
`docs/TROUBLESHOOTING.md`, and remove the sentences that say nothing is published yet. Commit this
before tagging, because the crates and wheels carry their README with them.

The Documentation workflow does what these files say, so change `scripts/follow-docs.py` with them.
For the commit with the new install commands it can pass only after everything is published: run it
again then. Before that commit it must be green.

The C archives, the wheels and the Go libraries each contain `THIRD-PARTY-LICENSES`, with the
licences of the crates and the Rust standard library in them. `scripts/third-party-licenses.py`
makes it during the build, which fails if a text is missing. There is nothing to do by hand.

## 2. Check that the names are free

Run this now, not days ahead. `404` means free, `200` means taken. crates.io treats `-` and `_` as the same.

```sh
for name in stable-fragmented-buffer dmxp; do
  printf '%s: ' "$name"
  curl -s -o /dev/null -w '%{http_code}\n' -A 'release-name-check' "https://crates.io/api/v1/crates/$name"
done
```

If either is taken, stop. A new name has to go into `Cargo.toml`, the dependency lines and the docs.

## 3. Log in

Create a token at https://crates.io/settings/tokens (the account needs a verified email address), then:

```sh
cargo login
```

## 4. Publish `stable-fragmented-buffer`

```sh
cd stable-fragmented-buffer
cargo test -- --test-threads=1
cargo publish --dry-run
cargo publish
git tag v0.1.0
git push origin v0.1.0
cd ..
```

## 5. Publish `dmxp`

`cargo publish` in step 4 waits until the crate is in the index, so this can follow directly.

```sh
cd DMXP-MPMC
cargo test -- --test-threads=1
cargo publish --dry-run -p dmxp
cargo publish -p dmxp
git tag v0.1.0
git push origin v0.1.0
cd ..
```

`dmxp-tui` is marked `publish = false`.

## 6. Publish the Python package

Use the wheels that CI built for the tagged commit: they work on older systems, and contain no paths from
your machine. There is no source package, because building needs both repositories. First check that
https://pypi.org/project/dmxp/ says "not found", or is yours. Take the run ID from the Python workflow.

```sh
gh run download RUN_ID -R neerajvipparla/DMXP-MPMC -D wheels
ls wheels/*/*.whl   # six: glibc and musl (Alpine) Linux on x86_64 and arm64, macOS arm64 and Intel
python3 -m venv release-venv
release-venv/bin/pip install twine
release-venv/bin/twine check wheels/*/*.whl
release-venv/bin/twine upload wheels/*/*.whl
```

## 7. Attach the C archives to a GitHub release

The C package workflow builds them for Linux x86_64 and arm64 (glibc 2.28 or later) and macOS arm64 and
Intel (11.0 or later), and compiles and runs the C example against each. It publishes nothing itself.
Take the run ID of that workflow for the tagged commit.

```sh
gh run download RUN_ID -R neerajvipparla/DMXP-MPMC -p 'c-package-*' -D c-packages
ls c-packages/*/*.tar.gz   # four
(cd c-packages && shasum -a 256 */*.tar.gz | sed 's|  .*/|  |' >SHA256SUMS)
gh release create v0.1.0 -R neerajvipparla/DMXP-MPMC --verify-tag --title v0.1.0 --notes 'See CHANGELOG.md.' \
    c-packages/*/*.tar.gz c-packages/SHA256SUMS
```

To build and test one for the machine you are on (don't release it):

```sh
cd DMXP-MPMC
scripts/package-c.sh dist
scripts/test-c-package.sh dist/*.tar.gz   # uses shared memory, in the region c-package-test
```

## 8. Publish the Go package

It needs two Go modules: the compiled libraries, in a repository of their own
(`github.com/neerajvipparla/DMXP-go-libraries`; the name is in `scripts/go-platforms.sh`), and the package
in `go/`. The Go libraries workflow builds the first for all six platforms, and tests each together
with the package. It publishes nothing itself. Take its run ID for the tagged commit.

Go's module proxy keeps a version for ever, so a tag can't be moved.

```sh
git clone https://github.com/neerajvipparla/DMXP-go-libraries   # create it empty the first time
rm -rf DMXP-go-libraries/*
gh run download RUN_ID -R neerajvipparla/DMXP-MPMC -n go-libraries -D DMXP-go-libraries
ls DMXP-go-libraries/*/libdmxp.a   # six
cd DMXP-go-libraries
git add -A
git commit -m v0.1.0
git tag v0.1.0
git push origin HEAD v0.1.0
cd ..
```

Then the package. Its release commit is not on `main`, where the package keeps using the library of
the checkout.

```sh
cd DMXP-MPMC
git switch --detach v0.1.0
scripts/use-go-libraries.sh go v0.1.0
(cd go && go mod tidy && go vet ./... && go test ./...)
git add go
git commit -m 'Go package v0.1.0'
git tag go/v0.1.0
git push origin go/v0.1.0
git switch main
cd ..
```

To build and test the library for the machine you are on:

```sh
cd DMXP-MPMC
scripts/package-go.sh dist/go-libraries
scripts/test-go-package.sh dist/go-libraries   # uses shared memory, in the region go-package-test
```

## 9. Check the result

In an empty folder outside both repositories:

```sh
cargo new release-check
cd release-check
cargo add dmxp@0.1.0
cargo build
```

In another empty folder, `go mod init check`, `go get github.com/neerajvipparla/DMXP-MPMC/go@v0.1.0`, and run
the program of `go/README.md`.

Then check that https://docs.rs/dmxp and https://docs.rs/stable-fragmented-buffer built.

## Later releases

Raise the versions in `Cargo.toml`, including the `sfb` version in DMXP's dependency line when DMXP needs
the newer store, add the changelog entries and repeat the steps above.
