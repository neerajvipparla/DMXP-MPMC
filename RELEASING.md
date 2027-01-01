# Releasing

Two crates, a Python package and C archives. The crates go in this order: `stable-fragmented-buffer` first, then `dmxp-mpmc`, which depends on it.
A published version can be yanked but never replaced or removed, so do the checks first.

Run these from the folder that holds both repositories side by side.

## 1. Before publishing

Both repositories are public at the URLs in their `Cargo.toml`, the release commits are on `main`, CI is
green, and `git status` is clean in both.

Set the release date in both `CHANGELOG.md` files (replace `unreleased`) and commit.

Put the registry install commands into both repositories' `README.md`: `cargo add dmxp-mpmc` and
`pip install dmxp` here, `cargo add stable-fragmented-buffer` there. Do the same in
`python/README.md` (the PyPI page), `docs/GETTING_STARTED.md` and `docs/TROUBLESHOOTING.md`, and
remove the sentences that say nothing is published yet. Commit this before tagging, because the
crates and wheels carry their README with them.

## 2. Check that the names are free

Run this now, not days ahead. `404` means free, `200` means taken. crates.io treats `-` and `_` as the same.

```sh
for name in stable-fragmented-buffer dmxp-mpmc; do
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

## 5. Publish `dmxp-mpmc`

`cargo publish` in step 4 waits until the crate is in the index, so this can follow directly.

```sh
cd DMXP-MPMC
cargo test -- --test-threads=1
cargo publish --dry-run -p dmxp-mpmc
cargo publish -p dmxp-mpmc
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

## 8. Check the result

In an empty folder outside both repositories:

```sh
cargo new release-check
cd release-check
cargo add dmxp-mpmc@0.1.0
cargo build
```

Then check that https://docs.rs/dmxp-mpmc and https://docs.rs/stable-fragmented-buffer built.

## Later releases

Raise the versions in `Cargo.toml`, including the `sfb` version in DMXP's dependency line when DMXP needs
the newer store, add the changelog entries and repeat the steps above.
