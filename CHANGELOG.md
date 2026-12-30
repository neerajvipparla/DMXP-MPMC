# Changelog

## 0.1.0 (unreleased)

First public beta. The API, the C ABI and the shared-memory layout may still change.

- Lock-free multi-producer, multi-consumer message queue in shared memory, for processes on one machine
  (Linux and macOS).
- Channels with blocking and non-blocking receive, and batch operations.
- Large messages go through `stable-fragmented-buffer`.
- Recovery when a process using the queue dies.
- A C interface (`include/dmxp.h`, built as a `cdylib`).
- A Python package, `dmxp`.
