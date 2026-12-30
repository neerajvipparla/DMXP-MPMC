# CLAUDE.md

Guidance for Claude Code in this repository.

DMXP is a multi-producer, multi-consumer message queue in shared memory, for processes on one
machine (Linux and macOS). Rust library `dmxp-mpmc` (`cdylib` and `rlib`), C interface,
Python package. Beta; delivery is at most once.

The store for messages over 921 bytes is `stable-fragmented-buffer` (`sfb` in the code), a
path dependency at `../stable-fragmented-buffer`. Nothing builds without it.

## Commands

```sh
cargo build --workspace --all-targets
cargo test -- --test-threads=1                        # tests share machine-wide names
cargo test --test crash                               # one file
cargo test --release --features loom --test loom_model
python -m unittest discover -s python/tests           # after cargo build --release
python3 -B tests_py/feature.py                        # after building --release and reset_region
cargo run -p dmxp-tui                                 # terminal monitor
DMXP_REGION=myname cargo run --release --example reset_region
```

- `cargo bench --bench queue` and `scripts/bench.sh` delete the region they use
  (`DMXP_REGION`, or the default).
- Set `DMXP_REGION` when you run programs by hand. Never delete lock files or shared memory
  while a program uses the region; use `reset_region`.
- CI (`.github/workflows/`) runs Linux x86_64, Linux arm64 and macOS.

## Layout

| Path | Contents |
|---|---|
| `src/MPMC/` | `ChannelBuilder`, `Producer`, `Consumer` |
| `src/MPMC/Buffer/` | the ring (`Buffer_impl.rs`) and every shared structure (`layout.rs`) |
| `src/Core/region/` | opening, locks, who is alive, recovery, leftovers |
| `src/Core/sfu/` | opening the large-message store |
| `src/ffi.rs`, `include/dmxp.h` | C interface |
| `python/` | package `dmxp`, on the C interface |
| `tui/` | monitor (`dmxp-tui`, not published) |

Design: `docs/ARCHITECTURE.md`, `docs/walkthrough.md`, `docs/MEMORY_LAYOUT.md`. Files and
shared-memory names: `docs/OPERATIONS.md`. User documentation: `docs/README.md`.

## Rules

- Any process may die at any instant. Recovery depends on the order of steps in send and
  receive: read `region/claims.rs` and `region/leftovers.rs` before changing it, and update the
  loom models.
- Shared-memory contents are untrusted: no panics, check bounds.
- A layout change raises `LAYOUT_VERSION` and updates `docs/MEMORY_LAYOUT.md`.
- A C interface change updates `include/dmxp.h` and `python/src/dmxp/_ffi.py`. Result codes
  never change value.
- A change in behaviour updates the user documentation.
