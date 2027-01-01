"""Looking at whole regions, and resetting them. Used by the `dmxp` command."""

from __future__ import annotations

import ctypes as c
import json
import mmap
import os
import pwd
import struct
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

from ._ffi import DMXPError, last_error, library


def _name(region: Optional[str]) -> Optional[bytes]:
    return None if region is None else region.encode("utf-8", "surrogateescape")


def read_status(region: Optional[str] = None) -> Dict[str, Any]:
    """What dmxp_status_json says about a region; see dmxp.h for the fields.

    None is the region named by DMXP_REGION, or the default one."""
    call = library().dmxp_status_json
    call.restype, call.argtypes = c.c_int32, [c.c_char_p, c.c_char_p, c.c_size_t]
    size = 16 * 1024
    while True:
        buf = c.create_string_buffer(size)
        length = call(_name(region), buf, size)
        if length < 0:
            raise DMXPError(last_error(), length)
        if length < size:
            return json.loads(buf.value)
        size = 2 * length  # it may have grown by the next call


def reset_region(region: Optional[str] = None, force: bool = False) -> None:
    """Destroy a region with all its messages."""
    call = library().dmxp_region_reset
    call.restype, call.argtypes = c.c_int32, [c.c_char_p, c.c_bool]
    code = call(_name(region), force)
    if code < 0:
        raise DMXPError(last_error(), code)


# The start of a region, see docs/MEMORY_LAYOUT.md: magic, version, two counts, state, ..., name.
_HEADER = struct.Struct("=QIIII64x40s")
_MAGIC = 0x444D58505F4D454D
_READY = 2


def _name_in_header(header: bytes) -> Optional[str]:
    if len(header) < _HEADER.size:
        return None
    magic, _, _, _, state, name = _HEADER.unpack_from(header)
    if magic != _MAGIC or state != _READY:
        return None
    return name.rstrip(b"\0").decode("utf-8", "replace") or None


def region_names(platform: str = sys.platform, shm: Path = Path("/dev/shm")) -> List[str]:
    """Names of the regions on this machine that this user can read. Only a help for people:
    it leaves out whatever it can't read."""
    headers = []
    if platform == "darwin":
        # Shared memory can't be listed here, but each region has a folder with its lock files.
        locks = Path(pwd.getpwuid(os.geteuid()).pw_dir, "Library/Application Support/dmxp")
        try:
            headers = [_read_posix(f"/dmxp_{name}") for name in os.listdir(locks)]
        except OSError:
            pass
    else:
        for path in [shm / "dmxp_alloc_v2", *shm.glob("dmxp_r_*")]:
            try:
                with open(path, "rb") as file:
                    headers.append(file.read(_HEADER.size))
            except OSError:
                pass  # missing, a folder, or somebody else's
    return sorted(filter(None, map(_name_in_header, headers)))


def _read_posix(name: str) -> bytes:
    try:
        from _posixshmem import shm_open

        fd = shm_open(name, os.O_RDONLY, mode=0)
    except (ImportError, OSError):
        return b""
    try:
        with mmap.mmap(fd, _HEADER.size, prot=mmap.PROT_READ) as memory:
            return memory[:]
    except (OSError, ValueError):
        return b""
    finally:
        os.close(fd)
