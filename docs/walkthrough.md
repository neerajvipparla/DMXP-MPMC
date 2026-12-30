> **Historical note.** This file describes an old version of DMXP and is wrong about the
> current code. See [ARCHITECTURE.md](ARCHITECTURE.md).

# Repository Walkthrough: DMXP-MPMC & stable-fragmented-buffer

## 1. DMXP-MPMC — Shared-Memory Message Queue

**Purpose:** Ultra-low-latency, cross-language, multi-producer multi-consumer (MPMC) message queue using Linux shared memory (`/dev/shm`). Designed for HFT, AI/ML pipelines, robotics, and localhost microservices.

### Architecture

```mermaid
graph TD
    A["ChannelBuilder"] --> B["SharedMemoryAllocator"]
    B --> C["LinuxSharedMemory (mmap)"]
    B --> D["ChannelPartition"]
    D --> E["RingBuffer (lock-free)"]
    F["Producer"] -->|"send / send_batch"| E
    E -->|"dequeue"| G["Consumer"]
    E -->|"futex_wake / futex_wait"| H["Futex Signaling"]
    I["FFI Layer (C ABI)"] --> F
    I --> G
```

### Key Modules

| Module | Location | Role |
|---|---|---|
| **SharedMemory** | SharedMemory.rs | Cross-platform abstraction over mmap/`memfd_create`. Creates/attaches to `/dev/shm` regions. 128-byte aligned. |
| **futex** | futex.rs | Linux futex syscalls for wait/wake signaling; yields on non-Linux. |
| **alloc** | mod.rs | SharedMemoryAllocator — manages a global shared memory region with a `GlobalHeader`, channel table (`MAX_CHANNELS` entries), bump allocator. ChannelPartition wraps a single channel's ring buffer. |
| **RingBuffer** | Buffer_impl.rs | Lock-free MPMC ring buffer using atomic CAS on per-slot sequence numbers. Supports single enqueue/dequeue and batch operations. Each slot has inline payload space (`MSG_INLINE`). |
| **Producer** | producer.rs | send() / send_batch() — writes MessageMeta + payload into ring buffer slots, signals consumer via futex. |
| **Consumer** | consumer.rs | receive() / receive_blocking() / receive_timeout() — dequeues from ring buffer. Supports blocking (futex wait) and timeout modes. |
| **ChannelBuilder** | builder.rs | Builder pattern: configure buffer_size, channel_id, capacity → build Producer or Consumer. Auto-creates/attaches to shared memory. |
| **FFI** | ffi.rs | C ABI (`extern "C"`) — `dmxp_producer_new/send/send_batch/free`, `dmxp_consumer_new/receive/receive_ext/free`, `dmxp_channel_count/list_channels`. Used by Python, Go, C consumers. |

### Data Flow

1. **Producer** calls `ChannelBuilder::build_producer()` → allocator creates/attaches SHM, creates channel
2. `producer.send(msg)` → atomically reserves a ring buffer slot (CAS on `head`), writes MessageMeta + payload, publishes via sequence number, calls futex_wake
3. **Consumer** calls `ChannelBuilder::build_consumer()` → attaches to existing SHM + channel
4. `consumer.receive()` → atomically reads from `tail`, copies payload out, advances sequence number

### Key Design Choices

- **Lock-free ring buffer** with per-slot sequence numbers (Lamport-like MPMC pattern)
- **Shared memory** via `/dev/shm` for zero-copy IPC across languages
- **Futex-based** blocking/waking for low-latency consumer notification
- **Linux-only** (non-Linux stubs exist but return `Unsupported`)
- Builds as both `cdylib` (FFI) and `rlib` (Rust library)

---

## 2. stable-fragmented-buffer — Pointer-Stable Blob Store

**Purpose:** A high-performance, in-memory blob storage system that grows dynamically **without invalidating existing pointers**. Uses fixed-size pages so data is never relocated. Elastic lifecycle management prevents allocation latency spikes and memory thrashing.

### Architecture

```mermaid
graph TD
    A["PinnedBlobStore"] -->|"append(data)"| B["Page (lock-free CAS)"]
    A -->|"get(handle)"| B
    A -->|"allocate_page"| C["SegmentedBackend (HashMap of Pages)"]
    D["LifecycleManager"] -->|"cleanup_acknowledged"| A
    D -->|"background thread"| D
    A -->|"prefetch"| C
    A --> E["Config (page_size, threshold, decay, TTL)"]
    B --> F["EntryMetadata (ack, expire)"]
```

### Key Modules

| Module | Location | Role |
|---|---|---|
| **PinnedBlobStore** | store.rs | Main API: append() → BlobHandle, get(), acknowledge(), cleanup_acknowledged(). Manages active page, prefetching, free-page recycling (min-heap). |
| **Page** | page.rs | Fixed-size memory page. Lock-free try_append() via `AtomicUsize` CAS. Tracks entries via `Vec<EntryMetadata>`. Supports partial append for multi-page writes. Decay logic (empty timestamp → timeout). |
| **SegmentedBackend** | segmented.rs | `HashMap<u32, Page>` — heap-allocated pages. Implements `StorageBackend` trait. |
| **LifecycleManager** | lifecycle.rs | Background thread runs maintenance_cycle() periodically; frees decayed pages. Uses `Weak<PinnedBlobStore>` to auto-stop when store is dropped. |
| **Types** | types.rs | BlobHandle (32 bytes: page_id, offset, size, timestamp, generation, end_page_id, total_size), Config, `BlobError` enum. |
| **Profiler** | `src/profiling/` | Metrics collection for append/get latencies. |

### Data Flow

1. `PinnedBlobStore::new(config)` → allocates initial page via `SegmentedBackend`
2. `store.append(data)` → tries current page's `try_append()` (CAS on `used` counter). If page full, allocates next page. If data > page size, uses `append_multi_page()`. Returns `BlobHandle`.
3. `store.get(&handle)` → reads `page_id` + `offset` from handle, fetches page from backend, copies slice
4. `store.acknowledge(&handle)` → marks entry for cleanup
5. `LifecycleManager` runs periodically → scans pages for fully-acknowledged/expired entries → frees decayed empty pages, recycles IDs

### Key Design Choices

- **Pointer stability**: data is never moved; pages are allocated independently and never reallocated
- **Page prefetching** at 80% threshold to eliminate allocation latency
- **Decay with hysteresis**: empty pages kept alive for `decay_timeout_ms` before freeing
- **Free-page recycling** via `BinaryHeap<Reverse<u32>>` (min-heap to fill holes)
- **Multi-page spanning** for data larger than a single page
- **TTL-based** entry expiration + explicit acknowledgment
- **Thread-safe** via `parking_lot::RwLock` on backend + atomics on pages

---

## 3. How They Relate

Both are part of the **DMXP** (Dual-Mode Exchange Protocol) project — a systems-level data infrastructure:

| Aspect | DMXP-MPMC | stable-fragmented-buffer |
|---|---|---|
| **Purpose** | Message passing (queue) | Blob storage (buffer) |
| **Memory model** | Shared memory (IPC, `/dev/shm`) | In-process heap pages |
| **Concurrency** | Lock-free ring buffer (atomic CAS) | Lock-free append (atomic CAS) |
| **Data lifecycle** | Consume-once from queue | TTL + explicit acknowledge |
| **Cross-language** | Yes (C FFI) | Rust only |
| **Platform** | Linux only | Cross-platform |

> [!TIP]
> These two can work together: DMXP-MPMC passes `BlobHandle` references between processes, while stable-fragmented-buffer stores the actual large payloads in a pointer-stable buffer, avoiding the need to copy large blobs through the ring buffer.
