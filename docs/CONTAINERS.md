# Containers

Containers on one machine can pass messages to each other like other programs. They need to
share `/dev/shm` and run as the same user ID. They need not share a network, or see each other's
processes.

## Two containers that share a region

In the folder that holds both repositories (see [Getting started](GETTING_STARTED.md#get-the-source)),
make five files.

`Dockerfile`:

```dockerfile
FROM python:3.13 AS build
RUN curl --proto =https --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
COPY stable-fragmented-buffer /src/stable-fragmented-buffer
COPY DMXP-MPMC /src/DMXP-MPMC
RUN PATH="$HOME/.cargo/bin:$PATH" pip wheel /src/DMXP-MPMC/python --no-deps -w /wheels

FROM python:3.13-slim
COPY --from=build /wheels /wheels
RUN pip install /wheels/*.whl
WORKDIR /app
COPY sender.py receiver.py ./
ENV PYTHONUNBUFFERED=1
```

`.dockerignore`:

```gitignore
**/target
**/.git
```

`sender.py`:

```python
import time

from dmxp import Producer

with Producer("jobs") as jobs:
    n = 0
    while True:
        n += 1
        jobs.send(f"job {n}")
        time.sleep(1)
```

`receiver.py`:

```python
from dmxp import Consumer

with Consumer("jobs") as jobs:
    for message in jobs:
        print("got:", message.text())
```

`compose.yaml`:

```yaml
services:
  sender:
    image: myapp
    command: python sender.py
    user: "1000:1000"
    environment:
      DMXP_REGION: myapp
    volumes:
      - shared-memory:/dev/shm:nocopy

  receiver:
    image: myapp
    command: python receiver.py
    user: "1000:1000"
    environment:
      DMXP_REGION: myapp
    volumes:
      - shared-memory:/dev/shm:nocopy

volumes:
  shared-memory:
    driver_opts:
      type: tmpfs
      device: tmpfs
      o: size=2g,mode=1777
```

Build the image and start both:

```sh
docker build -t myapp .
docker compose up -d
```

`docker compose logs receiver` shows `got: job 1`, and one more each second.

## What each line is for

| Line | Why |
|---|---|
| `shared-memory:/dev/shm` | Both containers get the same shared memory. The regions, the large messages and the lock files are all there, so nothing else has to be shared. |
| `:nocopy` | Starts empty, whatever the image has in `/dev/shm`. |
| `type: tmpfs`, `device: tmpfs` | The volume is memory, not a folder on disk. |
| `size=2g` | The most it may use. Without it, half of the machine's memory. Count 128 MB for each region, and up to 1 GB for its large messages. Docker's `shm_size` has no effect on a volume. |
| `mode=1777` | Every user may create files there, as on any Linux. |
| `user` | The same ID in all containers that share a region. DMXP refuses the files of another user. Any ID will do. |
| `DMXP_REGION` | The same name in both. Not needed if the code names the region, or if all use the default. |

- The memory is freed, and the messages are gone, when the last container that uses the volume
  stops. While one of them runs, the others can stop, start again and carry on.
- Shared memory counts towards the memory limit of the container that first writes to it. Leave
  room for that if you set `mem_limit`.
- All containers must have the same version of DMXP.

## When a container dies

DMXP knows that a process is alive because it holds a lock on a file in `/dev/shm`. The kernel
releases the lock when the process ends, also in another container. Process IDs don't matter, so
you need no shared `pid`. In `dmxp status` each process has the ID that it has in its own
container: often 1, for all of them.

Kill the sender, and ask the receiver's container what it sees:

```sh
docker compose kill sender
docker compose exec receiver dmxp doctor
```

It says `Channel "jobs" has 1 receiver but no sender`. The receiver waits, and goes on when a
sender is back:

```sh
docker compose start sender
```

To be told in the program, use [`disconnect_after`](GUIDE.md#notice-that-all-senders-are-gone).

## When no messages arrive

Run `dmxp doctor` in the container that waits, as above.

| It says | Cause |
|---|---|
| `Channel "jobs" has 1 receiver but no sender; nothing was ever sent to it` | The containers don't share `/dev/shm`, or use different regions or channels. Compare the `volumes` lines, `DMXP_REGION` and the names in the code. |
| `belongs to user` | The containers run as different users. Give them the same `user`, run `docker compose down -v`, and start again. |
| `/dev/shm is only 64 MB` | The volume is not mounted at `/dev/shm`, so the container has Docker's default. |
| `/dev/shm is nearly full` | Receive the large messages that wait, or raise `size` and run `docker compose down -v` before you start again. |
| `was made by another version of DMXP` | Build all images with the same version, run `docker compose down -v`, and start again. |

`dmxp doctor` always notes that it runs in a container. That is not a problem.

Stop everything, and remove the volume:

```sh
docker compose down -v
```

## Other ways

- **One container** needs no volume. Give it more than 64 MB: `docker run --shm-size=2g`, or
  `shm_size: 2gb` in a Compose file.
- **`ipc`**: `ipc: shareable` with `shm_size` on one service, and `ipc: "service:sender"` on the others,
  shares `/dev/shm` too. But when the first container restarts it gets new, empty memory, and the
  others stay with the old one until they are restarted as well.
- **Programs outside containers**, on Linux: use `ipc: host` instead of the volume, and the same user
  ID as those programs. With Docker Desktop, containers can't share memory with programs of macOS or Windows.
- **Kubernetes**, for the containers of one pod: mount an `emptyDir` with `medium: Memory` at
  `/dev/shm` in each, with the same `runAsUser`. This is not part of our tests.
- Runtimes that give each container a kernel of its own, such as Kata Containers and gVisor, can't
  do this: the locks and the waking of receivers need one kernel.
