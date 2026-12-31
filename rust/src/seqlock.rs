use parking_lot::RwLock;
use pyo3::prelude::*;
use std::sync::atomic::{AtomicU64, Ordering};

/// Sequence-versioned `parking_lot::RwLock<Py<PyAny>>` (`AtomicU64` + `RwLock`)
/// safe for Python 3.13t/3.14t Free-Threading under `#![forbid(unsafe_code)]`.
///
/// Architectural note (why this is NOT a torn-read lock-free C seqlock):
/// - Reading a bare `PyObject*` without synchronization while a writer drops the
///   last reference would cause a `Py_INCREF` use-after-free UB in free-threaded
///   CPython. Guarding `Py<PyAny>` with `parking_lot::RwLock` eliminates UB while
///   allowing concurrent multi-core reads (~10–15ns uncontended; trade-off: reader
///   count updates share the lock cache line under extreme read-only contention).
/// - `seq` provides hardware-fenced monotonic even/odd sequence numbers.
/// - Displaced `Py<PyAny>` values and Python `__eq__` calls ALWAYS execute outside
///   the lock to prevent re-entrant callback deadlocks.
#[pyclass(frozen)]
#[cfg_attr(any(target_arch = "aarch64", target_arch = "arm64ec"), repr(align(128)))]
#[cfg_attr(not(any(target_arch = "aarch64", target_arch = "arm64ec")), repr(align(64)))]
pub struct NativeSeqLock {
    seq: AtomicU64,
    value: RwLock<Py<PyAny>>,
}

#[pymethods]
impl NativeSeqLock {
    #[new]
    pub fn new(initial_value: Py<PyAny>) -> Self {
        Self {
            seq: AtomicU64::new(0),
            value: RwLock::new(initial_value),
        }
    }

    /// Concurrent read of the current Python object reference.
    #[inline]
    pub fn read(&self, py: Python<'_>) -> Py<PyAny> {
        let guard = self.value.read();
        guard.clone_ref(py)
    }

    /// Return a consistent `(sequence, value)` snapshot pair.
    #[inline]
    pub fn read_with_seq(&self, py: Python<'_>) -> (u64, Py<PyAny>) {
        let guard = self.value.read();
        let seq = self.seq.load(Ordering::Acquire);
        let val = guard.clone_ref(py);
        (seq, val)
    }

    /// Replace stored object atomically and advance sequence by 2.
    pub fn write(&self, new_value: Py<PyAny>) {
        let _old = {
            let mut guard = self.value.write();
            self.seq.fetch_add(1, Ordering::AcqRel);
            let old = std::mem::replace(&mut *guard, new_value);
            self.seq.fetch_add(1, Ordering::Release);
            old
        };
        // `_old` drops here AFTER `guard` has been released.
    }

    #[inline]
    pub fn get_version(&self) -> u64 {
        self.seq.load(Ordering::Acquire)
    }

    #[inline]
    pub fn read_seq(&self) -> u64 {
        self.seq.load(Ordering::Acquire)
    }

    /// Compare-and-set matching both `expected_seq` and `expected_value`.
    /// Never invokes Python `__eq__` or `__del__` while holding the Rust lock.
    pub fn cas(
        &self,
        py: Python<'_>,
        expected_seq: u64,
        expected_value: Py<PyAny>,
        new_value: Py<PyAny>,
    ) -> PyResult<bool> {
        // Fast path: check sequence and pointer identity under write lock.
        let maybe_current: Option<Py<PyAny>> = {
            let mut guard = self.value.write();
            if self.seq.load(Ordering::Acquire) != expected_seq {
                return Ok(false);
            }
            if guard.as_ptr() == expected_value.as_ptr() {
                self.seq.fetch_add(1, Ordering::AcqRel);
                let _old = std::mem::replace(&mut *guard, new_value);
                self.seq.fetch_add(1, Ordering::Release);
                drop(guard);
                drop(_old);
                return Ok(true);
            }
            Some(guard.clone_ref(py))
        };

        // Slow path: run Python `__eq__` OUTSIDE the lock.
        if let Some(current_ref) = maybe_current {
            let is_eq = current_ref.bind(py).eq(expected_value.bind(py))?;
            if !is_eq {
                return Ok(false);
            }
            // Re-acquire lock and confirm sequence did not advance during `__eq__`.
            let old_opt = {
                let mut guard = self.value.write();
                if self.seq.load(Ordering::Acquire) == expected_seq
                    && guard.as_ptr() == current_ref.as_ptr()
                {
                    self.seq.fetch_add(1, Ordering::AcqRel);
                    let old = std::mem::replace(&mut *guard, new_value);
                    self.seq.fetch_add(1, Ordering::Release);
                    Some(old)
                } else {
                    None
                }
            };
            return Ok(old_opt.is_some());
        }
        Ok(false)
    }

    /// Value-based compare-and-set (safe against concurrent mutations during `__eq__`).
    pub fn cas_value(
        &self,
        py: Python<'_>,
        expected_value: Py<PyAny>,
        new_value: Py<PyAny>,
    ) -> PyResult<bool> {
        loop {
            let (snap_seq, current_ref) = {
                let mut guard = self.value.write();
                if guard.as_ptr() == expected_value.as_ptr() {
                    self.seq.fetch_add(1, Ordering::AcqRel);
                    let old = std::mem::replace(&mut *guard, new_value);
                    self.seq.fetch_add(1, Ordering::Release);
                    drop(guard);
                    drop(old);
                    return Ok(true);
                }
                (self.seq.load(Ordering::Acquire), guard.clone_ref(py))
            };

            // Evaluate Python equality strictly outside lock.
            let is_eq = current_ref.bind(py).eq(expected_value.bind(py))?;
            if !is_eq {
                return Ok(false);
            }

            let committed = {
                let mut guard = self.value.write();
                if self.seq.load(Ordering::Acquire) == snap_seq
                    && guard.as_ptr() == current_ref.as_ptr()
                {
                    self.seq.fetch_add(1, Ordering::AcqRel);
                    let old = std::mem::replace(&mut *guard, new_value);
                    self.seq.fetch_add(1, Ordering::Release);
                    drop(guard);
                    drop(old);
                    return Ok(true);
                }
                false
            };
            if !committed {
                // Another writer changed the value while `__eq__` ran; re-evaluate.
                continue;
            }
        }
    }
}
