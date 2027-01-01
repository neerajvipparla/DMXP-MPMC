# Operating DMXP

## Environment variables

| Variable | Effect |
|---|---|
| `DMXP_REGION` | Region to use when the code does not name one. 1 to 40 bytes. Unset or empty means `default`. |
| `DMXP_REGION_SIZE` | Size of a new region when the code does not give one: bytes, or a number with `K`, `M` or `G`. At least `1M`. |
| `SFB_HUGEPAGES` | `1` asks for huge pages for the large-message store. |

Processes talk only if they use the same region, as the same user.

## The `dmxp` command

The Python package installs a `dmxp` command.

| Command | Does |
|---|---|
| `dmxp status` | Shows the channels, the waiting messages, and who sends and receives |
| `dmxp send jobs "hi"` | Sends a message to channel `jobs` |
| `dmxp peek jobs` | Shows the next message of a channel, and removes nothing |
| `dmxp reset` | Deletes the region. Refuses while programs are running. |
| `dmxp doctor` | Checks shared-memory size, user ID, library version and channels with receivers but no sender, and says how to fix each |

Set `DMXP_REGION` to use it on another region than the default.

## Where things are

`<region>` is `dmxp_alloc_v2` for the default region. For another name it is `dmxp_r_` plus
the first 10 hex digits of the SHA-256 of the name (`printf %s myname | shasum -a 256`).

| Item | Linux | macOS |
|---|---|---|
| Region | `/dev/shm/<region>` | POSIX shared memory `/dmxp_<region>` (not visible as a file) |
| Lock files | `/dev/shm/<region>.locks/` | `~/Library/Application Support/dmxp/<region>/` |
| Store | `/dev/shm/dmxp_ovf_v2_ctrl` or `/dev/shm/dmxp<hash>_ctrl`, and chunks `/dev/shm/sfb*` | POSIX shared memory with the same names |

The store also has a small lock file named `.sfb-*.lock`.

**Never delete lock files while a program is using the region.** DMXP uses them to tell which
processes are alive.

The region and its messages stay after all programs exit, until a reset or a reboot.

## Memory

A new region is 128 MB unless the code or `DMXP_REGION_SIZE` says otherwise. On Linux, if
`/dev/shm` is smaller than 512 MB, the default is a quarter of it. A channel of 1024 slots takes about 1.1 MB, so the default region
holds about 120 such channels. Large messages use 32 MB chunks outside the region, at most 32
chunks (1 GB) unless the Rust creator chose another limit. Unread messages never expire.

The region's size and the store's limit are fixed when the region is created. To change one,
reset the region.

A channel can be [grown](GUIDE.md#grow-a-channel) while it is in use, also by opening it with a larger capacity. The region needs room for
all the new slots. The space of the old ones stays taken until the channel is removed or the
region is reset.

## Containers

On Linux everything is in `/dev/shm`. Docker gives a container 64 MB. DMXP starts with that, but
the region is only 16 MB (about 14 channels of 1024 slots), and there is room for one 32 MB chunk
of large messages. For more than light use, give it more:

```sh
docker run --shm-size=2g your-image
```

Count 128 MB for each region plus up to 1 GB for its large messages.

`dmxp doctor` checks the size of shared memory and the user ID.

Containers that should talk to each other must share one `/dev/shm` (for example
`--ipc=shareable` on one and `--ipc=container:<name>` on the others, or a shared volume
mounted at `/dev/shm`) and run as the same user ID.

## The `dmxp` command

It comes with the Python package. `python -m dmxp` is the same.

| Command | What it does |
|---|---|
| `dmxp status` | Shows the channels, what waits in them, and which processes send and receive. `--json` is for programs; the fields are described in [`dmxp.h`](../include/dmxp.h). |
| `dmxp doctor` | Looks for problems and says what to do. Exit code 0: none, 1: found some, 2: wrong usage. |
| `dmxp send CHANNEL TEXT` | Sends one message, creating the channel if needed. With `-` as the text, sends standard input. |
| `dmxp peek CHANNEL` | Shows the next message and leaves it there. Creates nothing. |
| `dmxp reset` | See [below](#resetting-a-region). |

All take `--region NAME`; without it they use `DMXP_REGION`, or the default region. Only `peek`
shows what is in a message. `status` and `doctor` change nothing in the region and don't count as a
program that uses it.

## Resetting a region

A reset destroys the region and all its messages. The next program that opens it creates an
empty one. With the command of the Python package:

```sh
dmxp reset --region myname
```

It refuses while a live process has the region open, and names it. Add `--force` to reset anyway;
programs that were using it must then be restarted. `--force` asks first. In a script, where nobody
can answer, add `--yes`.

Without Python, run `DMXP_REGION=myname cargo run --release --example reset_region` in a source
checkout, adding `-- force` if needed. In code, call `Region::reset(name, force)` in Rust or
`dmxp_region_reset` in C.

A single channel, with its name and messages, can be removed with `Region::remove_channel` in
Rust or `dmxp_channel_remove` in C, when nothing has it open.

## Upgrading

During the beta the memory layout can change between versions, and all processes sharing a
region must run the same version.

The current layout is version 4. An earlier build used version 3. A region of another version is
refused (error -11), so after this update you must stop all programs and reset the region:

1. Stop the producers.
2. Let the consumers empty the channels, if the messages matter.
3. Stop all programs.
4. Update every program. The Rust crate is now `dmxp`, and the C library `libdmxp` (`-ldmxp`).
5. Reset the region.
6. Start the programs.

Versions 2 to 4 use other shared-memory names than version 1, so version 1 programs and newer
ones do not see each other's messages. A leftover version 1 queue (`dmxp_alloc`, `dmxp_ovf`) is
not touched.

## Errors

In Rust, calls return `std::io::Error`; `DmxpError::from_io` gives the exact cause.

| Message | C code | What to do |
|---|---|---|
| `the channel is full` (kind `WouldBlock` in Rust) | -4 | Nothing was sent. Start more receivers, or send again later. |
| `message is N bytes; the maximum is M` | -8 | Split the message. |
| `corrupt message skipped: ...` | -9 | One message was lost. Keep receiving. |
| `large message data is missing; message skipped` | -9 | Same. |
| `channel is empty and has no live producer` | -10 | Only for consumers that ask for it (`disconnect_after`). Start a producer, or call again to keep waiting. |
| `channel 255 has the name "jobs"; open it by that name` | -2 | Use the name. |
| `a channel name must ...`, `a channel number must be 0 to 255, not 256` | -2 | See [Channel names and numbers](GUIDE.md#channel-names-and-numbers). |
| `shared memory has layout version ...` | -11 | Stop all programs on the region, reset it, start one version. |
| `the large-message store has an incompatible layout version; ...` | -11 | Stop all programs, then reset with the newest version that used the region. |
| `the large-message store doesn't match its region: ...` | -6 | Reset the region. |
| `region ... doesn't exist; ...` / `region ... has no channel ...; ...` | -13 | From calls that look after a region, such as growing. Check `DMXP_REGION` and the name or number. |
| `out of shared memory` | -12 | Consume large messages, or give `/dev/shm` more room. When growing a channel, ask for fewer slots, or reset the region and make it larger. |
| `channel N still holds messages from before it last grew; ...` | -14 | Receive them, then grow again. |
| `too many channels` / `processes ...` / `threads ...` | -12 | Limits are 256 channels, 128 processes, 1024 threads. Use fewer. |
| `region is in use by a live process` | -14 | Stop that process before resetting, or force. |
| `channel is in use by a live process` | -14 | Close its handles before removing it. |
| `large-message store is in use by a live process` | -14 | A process may be frozen. Resume or stop it, then retry. |
| `handle was created before fork(); open a new one` | -6 | Open handles in the child. |
| `the region was reset; open it again` | -6 | Close the handles and open new ones. |
| `waited 10s for .../admin.lock; it was last taken by process N` | -6 | Process N is probably frozen. Resume or stop it. |

Other C codes: -1 a required pointer was null; -2 bad argument or buffer too small; -5 no
message (non-blocking); -7 no message before the timeout.

## Lost messages

Rust can read per-channel counters with `Region::channel_counters` (`lost_messages`,
`recovered_slots`, `corrupt_messages`). For other languages, `dmxp status --json` and
`dmxp_status_json` in C show `lost` and `corrupt` for each channel.
