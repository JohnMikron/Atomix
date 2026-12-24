use pyo3::prelude::*;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

/// Hardware-backed 64-bit signed atomic integer (cache-line padded to avoid false sharing).
#[pyclass(frozen)]
#[repr(align(64))]
pub struct NativeAtomicInt {
    inner: AtomicI64,
}

#[pymethods]
impl NativeAtomicInt {
    #[new]
    #[pyo3(signature = (initial = 0))]
    pub fn new(initial: i64) -> Self {
        Self {
            inner: AtomicI64::new(initial),
        }
    }

    #[inline]
    pub fn get(&self) -> i64 {
        self.inner.load(Ordering::Acquire)
    }

    #[inline]
    pub fn set(&self, value: i64) {
        self.inner.store(value, Ordering::Release);
    }

    #[inline]
    pub fn get_and_set(&self, value: i64) -> i64 {
        self.inner.swap(value, Ordering::AcqRel)
    }

    #[inline]
    #[pyo3(signature = (delta = 1))]
    pub fn inc(&self, delta: i64) -> i64 {
        self.inner.fetch_add(delta, Ordering::AcqRel).wrapping_add(delta)
    }

    #[inline]
    #[pyo3(signature = (delta = 1))]
    pub fn dec(&self, delta: i64) -> i64 {
        self.inner.fetch_sub(delta, Ordering::AcqRel).wrapping_sub(delta)
    }

    #[inline]
    pub fn add_and_get(&self, delta: i64) -> i64 {
        self.inner.fetch_add(delta, Ordering::AcqRel).wrapping_add(delta)
    }

    #[inline]
    pub fn get_and_add(&self, delta: i64) -> i64 {
        self.inner.fetch_add(delta, Ordering::AcqRel)
    }

    #[inline]
    pub fn compare_and_swap(&self, expected: i64, new_value: i64) -> bool {
        self.inner
            .compare_exchange(expected, new_value, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    #[inline]
    pub fn fetch_max(&self, value: i64) -> i64 {
        self.inner.fetch_max(value, Ordering::AcqRel)
    }

    #[inline]
    pub fn fetch_min(&self, value: i64) -> i64 {
        self.inner.fetch_min(value, Ordering::AcqRel)
    }

    fn __int__(&self) -> i64 {
        self.get()
    }

    fn __repr__(&self) -> String {
        format!("NativeAtomicInt({})", self.get())
    }
}

/// Hardware-backed atomic boolean (cache-line padded).
#[pyclass(frozen)]
#[repr(align(64))]
pub struct NativeAtomicBool {
    inner: AtomicBool,
}

#[pymethods]
impl NativeAtomicBool {
    #[new]
    #[pyo3(signature = (initial = false))]
    pub fn new(initial: bool) -> Self {
        Self {
            inner: AtomicBool::new(initial),
        }
    }

    #[inline]
    pub fn get(&self) -> bool {
        self.inner.load(Ordering::Acquire)
    }

    #[inline]
    pub fn set(&self, value: bool) {
        self.inner.store(value, Ordering::Release);
    }

    #[inline]
    pub fn swap(&self, value: bool) -> bool {
        self.inner.swap(value, Ordering::AcqRel)
    }

    #[inline]
    pub fn compare_and_swap(&self, expected: bool, new_value: bool) -> bool {
        self.inner
            .compare_exchange(expected, new_value, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    #[inline]
    pub fn toggle(&self) -> bool {
        !self.inner.fetch_xor(true, Ordering::AcqRel)
    }

    fn __bool__(&self) -> bool {
        self.get()
    }

    fn __repr__(&self) -> String {
        format!("NativeAtomicBool({})", self.get())
    }
}
