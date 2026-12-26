"""
Optional Native Rust Backend Loader with Automatic Pure-Python Fallback.

Attempts to import the compiled PyO3 extension `atomix_stm._native`.
If unavailable (e.g., pure-Python install on an unsupported target) or explicitly
disabled via `ATOMIX_DISABLE_NATIVE=1`, seamlessly falls back to pure Python.
"""

import os
import sys
from typing import Any, Dict, Optional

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
NativeAtomicBool: Optional[Any] = None
NativeSeqLock: Optional[Any] = None
NativeConcurrentDict: Optional[Any] = None
NativePersistentHashMap: Optional[Any] = None
NativeTransientHashMap: Optional[Any] = None
_native_backend_info: Optional[Any] = None

if not _DISABLE_NATIVE:
    try:
        from . import _native  # type: ignore[attr-defined]

        NativeClock = _native.NativeClock
        NativeTxIdGenerator = _native.NativeTxIdGenerator
        NativeAtomicInt = _native.NativeAtomicInt
        NativeAtomicBool = _native.NativeAtomicBool
        NativeSeqLock = _native.NativeSeqLock
        NativeConcurrentDict = _native.NativeConcurrentDict
        NativePersistentHashMap = _native.NativePersistentHashMap
        NativeTransientHashMap = _native.NativeTransientHashMap
        _native_backend_info = _native.backend_info
        HAS_NATIVE = True
        BACKEND_NAME = "rust"
    except ImportError:
        HAS_NATIVE = False
        BACKEND_NAME = "python"


def get_backend_info() -> Dict[str, Any]:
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
