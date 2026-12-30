"""
Optional Native Rust Backend Loader with Automatic Pure-Python Fallback.

Attempts to import the compiled PyO3 extension `atomix_stm._native`.
If unavailable (e.g., pure-Python install on an unsupported target) or explicitly
disabled via `ATOMIX_DISABLE_NATIVE=1`, seamlessly falls back to pure Python.
"""

import os
import sys
from typing import Any, Optional

_DISABLE_NATIVE = os.getenv("ATOMIX_DISABLE_NATIVE", "").strip().lower() in (
    "1",
    "true",
    "yes",
)

HAS_NATIVE: bool = False
BACKEND_NAME: str = "python"

NativeClock: Optional[Any] = None
NativeTxIdGenerator: Optional[Any] = None
NativeAtomicInt: Optional[Any] = None
NativeAtomicIntHandle: Optional[Any] = None
NativeAtomicBool: Optional[Any] = None
NativeSeqLock: Optional[Any] = None
NativeConcurrentDict: Optional[Any] = None
NativeLRUCache: Optional[Any] = None
NativePersistentHashMap: Optional[Any] = None
NativeTransientHashMap: Optional[Any] = None
_native_backend_info: Optional[Any] = None

if not _DISABLE_NATIVE:
    try:
        from . import _native

        NativeClock = _native.NativeClock
        NativeTxIdGenerator = _native.NativeTxIdGenerator
        NativeAtomicInt = _native.NativeAtomicInt
        NativeAtomicIntHandle = _native.NativeAtomicIntHandle
        NativeAtomicBool = _native.NativeAtomicBool
        NativeSeqLock = _native.NativeSeqLock
        NativeConcurrentDict = _native.NativeConcurrentDict
        NativeLRUCache = _native.NativeLRUCache
        NativePersistentHashMap = _native.NativePersistentHashMap
        NativeTransientHashMap = _native.NativeTransientHashMap
        _native_backend_info = _native.backend_info
        HAS_NATIVE = True
        BACKEND_NAME = "rust"
    except ImportError:
        HAS_NATIVE = False
        BACKEND_NAME = "python"


def get_backend_info() -> dict[str, Any]:
    """Return runtime metadata describing the active Atomix acceleration backend."""
    runtime_gil_enabled = bool(getattr(sys, "_is_gil_enabled", lambda: True)())
    if HAS_NATIVE and _native_backend_info is not None:
        info = dict(_native_backend_info())
        info.setdefault("extension_gil_used", False)
        info["runtime_gil_enabled"] = runtime_gil_enabled
        return info
    return {
        "backend": "python",
        "crate_version": None,
        "gil_used": False,
        "extension_gil_used": False,
        "runtime_gil_enabled": runtime_gil_enabled,
        "free_threading_safe": True,
        "hardware_atomics": False,
        "native_disabled_by_env": _DISABLE_NATIVE,
    }


def assert_nogil_rust() -> dict[str, Any]:
    """
    Verify at startup that Atomix is running on free-threaded Python (`GIL=False`)
    with the compiled Rust `_native` backend active.

    Raises `RuntimeError` if either the GIL is enabled or the Rust extension is
    unavailable/disabled, preventing silent fallback in production services.
    """
    info = get_backend_info()
    if info.get("backend") != "rust":
        raise RuntimeError(
            "Atomix Rust `_native` backend is not active "
            f"(backend={info.get('backend')!r}, native_disabled_by_env={info.get('native_disabled_by_env')!r})."
        )
    if info.get("runtime_gil_enabled", True):
        raise RuntimeError(
            "Python GIL is currently enabled (runtime_gil_enabled=True). "
            "Run under free-threaded Python (python3.13t / python3.14t / PYTHON_GIL=0)."
        )
    return info
