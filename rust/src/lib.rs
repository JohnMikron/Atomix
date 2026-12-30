#![forbid(unsafe_code)]

mod atomics;
mod clock;
mod concurrent_dict;
mod hamt;
mod lru_cache;
mod seqlock;

use atomics::{NativeAtomicBool, NativeAtomicInt, NativeAtomicIntHandle};
use clock::{NativeClock, NativeTxIdGenerator};
use concurrent_dict::NativeConcurrentDict;
use hamt::{NativePersistentHashMap, NativeTransientHashMap};
use lru_cache::NativeLRUCache;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use seqlock::NativeSeqLock;

/// Return diagnostic metadata about the compiled Rust native backend.
#[pyfunction]
fn backend_info(py: Python<'_>) -> PyResult<Py<PyDict>> {
    let runtime_gil_enabled = py
        .import("sys")
        .and_then(|sys_mod| sys_mod.getattr("_is_gil_enabled"))
        .and_then(|fn_obj| fn_obj.call0())
        .and_then(|val| val.extract::<bool>())
        .unwrap_or(true);
    let info = PyDict::new(py);
    info.set_item("backend", "rust")?;
    info.set_item("crate_version", env!("CARGO_PKG_VERSION"))?;
    info.set_item("gil_used", false)?;
    info.set_item("extension_gil_used", false)?;
    info.set_item("runtime_gil_enabled", runtime_gil_enabled)?;
    info.set_item("free_threading_safe", true)?;
    info.set_item("hardware_atomics", true)?;
    Ok(info.unbind())
}

/// Optional native Rust accelerator for Atomix (`atomix_stm._native`).
///
/// Compiled with `#![forbid(unsafe_code)]` and `#[pymodule(gil_used = false)]`
/// (PEP 703 / PEP 779) so Python 3.13t / 3.14t does NOT re-enable the GIL upon import.
#[pymodule(gil_used = false)]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<NativeClock>()?;
    m.add_class::<NativeTxIdGenerator>()?;
    m.add_class::<NativeAtomicInt>()?;
    m.add_class::<NativeAtomicIntHandle>()?;
    m.add_class::<NativeAtomicBool>()?;
    m.add_class::<NativeSeqLock>()?;
    m.add_class::<NativeConcurrentDict>()?;
    m.add_class::<NativeLRUCache>()?;
    m.add_class::<NativePersistentHashMap>()?;
    m.add_class::<NativeTransientHashMap>()?;
    m.add_function(wrap_pyfunction!(backend_info, m)?)?;
    Ok(())
}
