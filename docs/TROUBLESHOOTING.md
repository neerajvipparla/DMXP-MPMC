# Troubleshooting

Start with `dmxp doctor`, which comes with the [Python package](../python/README.md). It checks the
machine and the region, and says what to do. `dmxp status` shows the channels, what waits in them,
and which processes send and receive. Both use `DMXP_REGION`, or take `--region NAME`.

What each error message means is in [Errors](OPERATIONS.md#errors). This page starts from what
you see. Two commands help first: `dmxp status` shows the channels and who uses them, and
`dmxp doctor` looks for common problems. They come with the Python package.

## Building and installing

| Symptom | Cause | Fix |
|---|---|---|
| Cargo cannot find `../stable-fragmented-buffer` | The second repository is not next to `DMXP-MPMC`. | Clone both into one folder. See [Try it](../README.md#try-it). |
| `pip install dmxp` or `cargo add dmxp` finds no package | DMXP is not published yet. | [Install from source](GETTING_STARTED.md#get-the-source). |
| `pip install` says `Cargo.toml not found: build dmxp from a checkout` | pip is older than 21.3, or you copied only the `python` folder. | `pip install --upgrade pip`, then install from the checkout. |
| `libdmxp... not found: run cargo build --release or set DMXP_LIB` | Python runs from a checkout and the library is not built. | Build it, or set `DMXP_LIB` to the library file. |
| `cannot load the DMXP library` | `DMXP_LIB` points to a missing or wrong file. | Fix or unset `DMXP_LIB`. |

## Opening a channel

| Symptom | Cause | Fix |
|---|---|---|
| `channel 255 has the name "jobs"; open it by that name` | A program opened a named channel by its number. | Use the name. |
| `channel capacity must be a power of two` | For example 1000. | Use 1024. |
| `a channel number must be 0 to 255` | For example 256. | Use a lower one, or a name. |
| `a channel name must ...` | The name is empty, over 64 bytes, has a control character, or starts or ends with a space. | Change the name. |
| `region name must be 1 to 40 bytes` | `DMXP_REGION` or the name in the code is too long. | Shorten it. |
| `DMXP_REGION_SIZE must be at least 1M` | A form such as `64MB` or `1.5G`. | Write `64M`, `1G` or a number of bytes. |
| `out of shared memory` when opening | The region has no room for another channel. | Use a smaller capacity, or reset the region and make it larger. See [Memory](OPERATIONS.md#memory). |
| `shared memory has layout version 3, this build needs 4` | The region is from an earlier build. | Stop all programs and reset the region. See [Upgrading](OPERATIONS.md#upgrading). |

## Messages do not arrive

| Symptom | Cause | Fix |
|---|---|---|
| The receiver waits, the sender says it sent | A typo in the channel name: each spelling is a channel of its own, and no error says so. | Run `dmxp status` or `dmxp doctor`, and correct the name. |
| The same | They use different regions or users. | Set the same `DMXP_REGION` or region name for both, run both as one user. In containers, see [Containers](CONTAINERS.md#when-no-messages-arrive). |
| A receiver gets only some of the messages | Another receiver takes the rest. Each message goes to one. | Use one channel for each receiver. |
| Old messages arrive after a restart | Messages stay in the region until they are taken. | Drain the channel at start, or [reset](OPERATIONS.md#resetting-a-region) the region. |
| A message is missing after a crash | Delivery is at most once. | See [Survive crashes](GUIDE.md#survive-crashes). |
| A receiver waits behind a sender that sends nothing | A paused sender (debugger, `SIGSTOP`) counts as alive. | Resume it or kill it. |

## Errors while running

| Symptom | Cause | Fix |
|---|---|---|
| A send fails with `the channel is full` (error -4) | Nobody made room in time. Nobody receives, or too slowly. | Start more receivers, or [give the send more time](GUIDE.md#handle-a-full-channel). For longer bursts, [grow the channel](GUIDE.md#grow-a-channel); if nobody receives, that only buys time. |
| `out of shared memory` when sending a large message | Unread large messages use up the store, or `/dev/shm` is full. | Receive them. In containers, raise `--shm-size`. |
| `receive` fails with `channel is empty and has no live producer` | The consumer was opened with `disconnect_after`, and no program has a producer for the channel. | Start one, or call again. See [Notice that all senders are gone](GUIDE.md#notice-that-all-senders-are-gone). |
| `receive` never gives up | It waits for ever unless the consumer has `disconnect_after`. With it, some program still has a producer, possibly the receiver itself. | Use a time limit or `disconnect_after`, or close that producer. |
| A smaller `capacity` seems to be ignored | A capacity means "at least". | To make a channel smaller, reset the region, or remove the channel. |
| `batch has more messages than the channel has slots` (error -2 in C and Python) | The batch can never fit. | Split it, or [grow the channel](GUIDE.md#grow-a-channel). |
| `handle was created before fork()` | A Rust or C child process uses the parent's handle. | Open the handle in the child. Python handles reopen by themselves. |
| `still holds messages from before it last grew` (error -14) | The channel was grown, and messages sent before that are still unread. | Receive them, then grow again. |
| `the shared memory of channel 3 is damaged` (error -6) | A program wrote over the channel's memory, for example through a wild pointer. Every send or receive that reaches the damaged place fails. | Stop the programs that use the channel and remove it, or [reset](OPERATIONS.md#resetting-a-region) the region. The messages in it are lost. |
| `the region was reset; open it again` | Someone reset the region. | Open new handles, or restart the program. |

## Reset and cleanup

| Symptom | Cause | Fix |
|---|---|---|
| `region is in use by a live process` | A program still has it open, or is paused. | Stop it. `-- force` with the [cargo command](OPERATIONS.md#resetting-a-region) resets anyway; then restart those programs. |
| The reset did nothing to your queue | It reset another region. | Run it with the same `DMXP_REGION`. |
| Shared memory stays used after all programs exit | The region and its messages stay until a reset or reboot. | Reset the region. Don't delete the files by hand while a program runs. |

To watch the channels of a region, use the [terminal monitor](TUI_DEMO_GUIDE.md).
