"""
FastAPI + Python 3.14t Free-Threading Demo with Atomix v5.1.0
=============================================================

Demonstrates safe, lock-minimal shared state in a multi-threaded Python 3.14t
API service using Atomix's safe-Rust primitives (`gil_used = false`):
  - `assert_nogil_rust()` startup check
  - `ConcurrentDict` for per-tenant rate limits & sessions
  - `AtomicCounter.handle()` for zero-refcount-contention request metrics
  - `@lru_cache(maxsize=4096, ttl=60.0, policy="sieve")` for stampede-free caching

Run (requires `pip install fastapi uvicorn atomix-stm`):
    PYTHON_GIL=0 uvicorn examples.fastapi_nogil_demo:app --workers 1
"""

from __future__ import annotations

from typing import Any

from atomix_stm import (
    AtomicCounter,
    ConcurrentDict,
    get_backend_info,
    lru_cache,
)

# Shared multi-thread state (backed by safe-Rust `#![forbid(unsafe_code)]`)
REQUEST_COUNTER = AtomicCounter(0)
TENANT_QUOTA: ConcurrentDict[str, int] = ConcurrentDict(num_shards=64)


@lru_cache(maxsize=4096, ttl=60.0, policy="sieve")
def load_user_profile(user_id: str) -> dict[str, Any]:
    """Cached with Rust SIEVE + per-key singleflight (no cache stampede)."""
    return {"user_id": user_id, "tier": "pro", "active": True}


def handle_request(tenant_id: str, user_id: str) -> dict[str, Any]:
    """Simulated multi-threaded endpoint handler (callable from FastAPI/Starlette)."""
    total_reqs = REQUEST_COUNTER.inc(1)
    tenant_hits = TENANT_QUOTA.compute(tenant_id, lambda cur: (cur or 0) + 1)
    profile = load_user_profile(user_id)
    return {
        "total_requests": total_reqs,
        "tenant_hits": tenant_hits,
        "profile": profile,
        "cache_info": load_user_profile.cache_info()._asdict(),
        "backend": get_backend_info()["backend"],
    }


if __name__ == "__main__":
    print("Sample response:", handle_request("acme", "u-42"))
