"""The C interface declared in include/dmxp.h, loaded with ctypes.

The library is the file named by the DMXP_LIB environment variable, else the one shipped
in this package, else (in a checkout) the newest one in the repository's target/.
"""

from __future__ import annotations

import ctypes as c
import os
import sys
from pathlib import Path
from typing import Optional

SUCCESS = 0
ERROR_NULL_POINTER = -1
ERROR_INVALID_ARG = -2
ERROR_CHANNEL_FULL = -4
ERROR_EMPTY = -5
ERROR_INTERNAL = -6
ERROR_TIMEOUT = -7
ERROR_MESSAGE_TOO_LARGE = -8
ERROR_CORRUPT = -9
ERROR_DISCONNECTED = -10
ERROR_INCOMPATIBLE_VERSION = -11
ERROR_OUT_OF_MEMORY = -12
ERROR_NOT_FOUND = -13
ERROR_BUSY = -14


class DMXPError(Exception):
    """A failed call. `code` is one of the ERROR_* values, or None if there is none."""

    def __init__(self, message: str, code: Optional[int] = None) -> None:
        super().__init__(message if code is None else f"{message} (error {code})")
        self.code = code


class Meta(c.Structure):
    """Metadata of a received message (FFIMessageMeta in dmxp.h)."""

    _fields_ = [
        ("message_id", c.c_uint64),
        ("timestamp_ns", c.c_uint64),
        ("channel_id", c.c_uint32),
        ("message_type", c.c_uint32),
        ("sender_pid", c.c_uint32),
        ("sender_runtime", c.c_uint16),
        ("flags", c.c_uint16),
        ("payload_len", c.c_uint32),
    ]


class Options(c.Structure):
    """Settings for opening a channel (dmxp_options in dmxp.h)."""

    _fields_ = [
        ("size", c.c_size_t),
        ("region", c.c_char_p),
        ("capacity", c.c_uint32),
        ("disconnect_after_ms", c.c_int32),
    ]


_library: Optional[c.CDLL] = None


def _find_library() -> str:
    explicit = os.environ.get("DMXP_LIB")
    if explicit:
        return explicit
    name = "libdmxp.dylib" if sys.platform == "darwin" else "libdmxp.so"
    here = Path(__file__).resolve()
    bundled = here.with_name(name)
    if bundled.exists():
        return str(bundled)
    # A checkout: <repository>/python/src/dmxp/_ffi.py
    if here.parents[2].name == "python":
        target = here.parents[3] / "target"
        built = [p for p in (target / "release" / name, target / "debug" / name) if p.exists()]
        if built:
            return str(max(built, key=lambda p: p.stat().st_mtime))
    raise DMXPError(f"{name} not found: run `cargo build --release` or set DMXP_LIB")


def library() -> c.CDLL:
    """Load the library once and declare its functions."""
    global _library
    if _library is not None:
        return _library
    try:
        lib = c.CDLL(_find_library())
    except OSError as e:
        raise DMXPError(f"cannot load the DMXP library: {e}") from e
    handle, size, psize = c.c_void_p, c.c_size_t, c.POINTER(c.c_size_t)
    pmeta, poptions = c.POINTER(Meta), c.POINTER(Options)
    code, text = c.c_int32, c.c_char_p
    for name, restype, argtypes in [
        ("dmxp_last_error", size, [c.c_char_p, size]),
        ("dmxp_last_error_code", code, []),
        ("dmxp_channel_grow", code, [text, text, c.c_uint32, c.POINTER(c.c_uint32)]),
        ("dmxp_channel_remove", code, [text, text]),
        ("dmxp_producer_open", handle, [text, poptions]),
        ("dmxp_producer_send_timeout", code, [handle, c.c_char_p, size, c.c_int32]),
        ("dmxp_producer_send_batch_timeout", code,
         [handle, c.POINTER(c.c_char_p), psize, size, c.c_int32]),
        ("dmxp_producer_free", None, [handle]),
        ("dmxp_consumer_open", handle, [text, poptions]),
        ("dmxp_consumer_receive_ext", code, [handle, c.c_int32, c.c_char_p, psize, pmeta]),
        ("dmxp_consumer_peek_timeout", code, [handle, c.c_int32, c.c_char_p, psize, pmeta]),
        ("dmxp_consumer_disconnected", code, [handle]),
        ("dmxp_consumer_free", None, [handle]),
    ]:
        function = getattr(lib, name)
        function.restype = restype
        function.argtypes = argtypes
    _library = lib
    return lib


def last_error() -> str:
    """The text of this thread's last failure in the library."""
    lib = library()
    need = lib.dmxp_last_error(None, 0)
    buf = c.create_string_buffer(need + 1)
    lib.dmxp_last_error(buf, len(buf))
    return buf.value.decode("utf-8", "replace")
