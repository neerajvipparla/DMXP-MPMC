# Changelog

## 0.1.0 (2026-12-30)

First public beta. The API, the C ABI and the shared-memory layout may still change.

- Lock-free multi-producer, multi-consumer message queue in shared memory, for processes on one machine
  (Linux and macOS).
- Channels with blocking and non-blocking receive, and batch operations.
- Large messages go through `stable-fragmented-buffer`.
- Recovery when a process using the queue dies.
- A channel can be grown while it is in use (`grow_channel`), without losing or reordering
  messages. A bigger channel only buys time if nobody receives. Shared-memory layout version 3.
- A C interface (`include/dmxp.h`, built as a `cdylib`).
- A Python package, `dmxp`.
