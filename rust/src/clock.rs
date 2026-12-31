use pyo3::prelude::*;
use std::sync::atomic::{AtomicU64, Ordering};

/// Cache-line padded hardware atomic global logical clock for MVCC/TL2.
///
/// Eliminates all lock contention on transaction start (`now`) and uses a single
/// hardware `fetch_add` instruction on write commits (`advance`).
#[pyclass(frozen)]
#[cfg_attr(any(target_arch = "aarch64", target_arch = "arm64ec"), repr(align(128)))]
#[cfg_attr(not(any(target_arch = "aarch64", target_arch = "arm64ec")), repr(align(64)))]
pub struct NativeClock {
    clock: AtomicU64,
}

#[pymethods]
impl NativeClock {
    #[new]
    #[pyo3(signature = (initial = 0))]
    pub fn new(initial: u64) -> Self {
        Self {
            clock: AtomicU64::new(initial),
        }
    }

    /// Read current logical time with Acquire ordering (lock-free).
    #[inline]
    pub fn now(&self) -> u64 {
        self.clock.load(Ordering::Acquire)
    }

    /// Atomically increment and return the new logical time with AcqRel ordering.
    #[inline]
    pub fn advance(&self) -> u64 {
        self.clock.fetch_add(1, Ordering::AcqRel) + 1
    }

    /// Reset logical clock to zero (or a specified value).
    #[pyo3(signature = (value = 0))]
    pub fn reset(&self, value: u64) {
        self.clock.store(value, Ordering::Release);
    }
}

/// Cache-line padded hardware atomic monotonic ID generator for transactions/refs.
#[pyclass(frozen)]
#[cfg_attr(any(target_arch = "aarch64", target_arch = "arm64ec"), repr(align(128)))]
#[cfg_attr(not(any(target_arch = "aarch64", target_arch = "arm64ec")), repr(align(64)))]
pub struct NativeTxIdGenerator {
    next: AtomicU64,
}

#[pymethods]
impl NativeTxIdGenerator {
    #[new]
    #[pyo3(signature = (start = 1))]
    pub fn new(start: u64) -> Self {
        Self {
            next: AtomicU64::new(start),
        }
    }

    #[inline]
    pub fn next_id(&self) -> u64 {
        self.next.fetch_add(1, Ordering::Relaxed)
    }

    #[pyo3(signature = (start = 1))]
    pub fn reset(&self, start: u64) {
        self.next.store(start, Ordering::Release);
    }
}
