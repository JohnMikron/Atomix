use parking_lot::RwLock;
use pyo3::exceptions::{PyKeyError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

/// Unboxed Rust storage for hot Python primitive values.
///
/// Storing exact `int` (fitting in `i64`), `float`, `bool`, `None`, and `str`
/// natively in Rust eliminates CPython `Py_INCREF` / `Py_DECREF` cache-line
/// bouncing across 8–32+ free-threaded worker threads while preserving exact
/// Python subclass identity for any custom or big-int object via `Py(Py<PyAny>)`.
pub(crate) enum StoredVal {
    Int(i64),
    Float(f64),
    Bool(bool),
    NoneVal,
    Str(Arc<str>),
    Py(Py<PyAny>),
}

impl StoredVal {
    #[inline]
    pub(crate) fn from_bound(val: &Bound<'_, PyAny>) -> Self {
        if val.is_none() {
            return StoredVal::NoneVal;
        }
        if val.is_exact_instance_of::<PyBool>() {
            if let Ok(b) = val.extract::<bool>() {
                return StoredVal::Bool(b);
            }
        } else if val.is_exact_instance_of::<PyInt>() {
            if let Ok(i) = val.extract::<i64>() {
                return StoredVal::Int(i);
            }
        } else if val.is_exact_instance_of::<PyFloat>() {
            if let Ok(f) = val.extract::<f64>() {
                // Keep NaN boxed as Py<PyAny> so `compare_and_swap` preserves
                // exact Python object identity (`cur is expected`) parity.
                if !f.is_nan() {
                    return StoredVal::Float(f);
                }
            }
        } else if val.is_exact_instance_of::<PyString>() {
            if let Ok(s) = val.extract::<&str>() {
                return StoredVal::Str(Arc::from(s));
            }
        }
        StoredVal::Py(val.clone().unbind())
    }

    #[inline]
    pub(crate) fn to_py(&self, py: Python<'_>) -> Py<PyAny> {
        match self {
            StoredVal::Int(i) => i.into_pyobject(py).unwrap().into_any().unbind(),
            StoredVal::Float(f) => f.into_pyobject(py).unwrap().into_any().unbind(),
            StoredVal::Bool(b) => (*b).into_pyobject(py).unwrap().to_owned().into_any().unbind(),
            StoredVal::NoneVal => py.None(),
            StoredVal::Str(s) => PyString::new(py, s.as_ref()).into_any().unbind(),
            StoredVal::Py(obj) => obj.clone_ref(py),
        }
    }

    #[inline]
    pub(crate) fn clone_with_py(&self, py: Python<'_>) -> Self {
        match self {
            StoredVal::Int(i) => StoredVal::Int(*i),
            StoredVal::Float(f) => StoredVal::Float(*f),
            StoredVal::Bool(b) => StoredVal::Bool(*b),
            StoredVal::NoneVal => StoredVal::NoneVal,
            StoredVal::Str(s) => StoredVal::Str(Arc::clone(s)),
            StoredVal::Py(obj) => StoredVal::Py(obj.clone_ref(py)),
        }
    }

    #[inline]
    pub(crate) fn into_py_drop_safe(self) -> Option<Py<PyAny>> {
        match self {
            StoredVal::Py(obj) => Some(obj),
            _ => None,
        }
    }
}

/// Fast key representation avoiding Python `__eq__` round-trips and bucket `Vec`
/// cloning for exact `str`, `i64`, and small (`<= 8`) pure `str`/`i64` `tuple`
/// keys while preserving full Python equality semantics (e.g. `1 == True` or
/// `(1, 1) == (1, True)` or custom `__eq__`) via fallback when any key is `Py`.
pub(crate) enum FastKey {
    Str(Arc<str>),
    Int(i64),
    Tuple(Box<[FastKey]>),
    Py(Py<PyAny>),
}

impl FastKey {
    #[inline]
    pub(crate) fn from_bound(key: &Bound<'_, PyAny>) -> Self {
        if key.is_exact_instance_of::<PyString>() {
            if let Ok(s) = key.extract::<&str>() {
                return FastKey::Str(Arc::from(s));
            }
        } else if key.is_exact_instance_of::<PyInt>() && !key.is_exact_instance_of::<PyBool>() {
            if let Ok(i) = key.extract::<i64>() {
                return FastKey::Int(i);
            }
        } else if key.is_exact_instance_of::<PyTuple>() {
            if let Ok(tup) = key.cast::<PyTuple>() {
                let n = tup.len();
                if n <= 8 {
                    let mut elems: Vec<FastKey> = Vec::with_capacity(n);
                    let mut all_primitive = true;
                    for item in tup.iter() {
                        if item.is_exact_instance_of::<PyString>() {
                            if let Ok(s) = item.extract::<&str>() {
                                elems.push(FastKey::Str(Arc::from(s)));
                                continue;
                            }
                        } else if item.is_exact_instance_of::<PyInt>()
                            && !item.is_exact_instance_of::<PyBool>()
                        {
                            if let Ok(i) = item.extract::<i64>() {
                                elems.push(FastKey::Int(i));
                                continue;
                            }
                        }
                        all_primitive = false;
                        break;
                    }
                    if all_primitive {
                        return FastKey::Tuple(elems.into_boxed_slice());
                    }
                }
            }
        }
        FastKey::Py(key.clone().unbind())
    }

    #[inline]
    pub(crate) fn to_py(&self, py: Python<'_>) -> Py<PyAny> {
        match self {
            FastKey::Str(s) => PyString::new(py, s.as_ref()).into_any().unbind(),
            FastKey::Int(i) => i.into_pyobject(py).unwrap().into_any().unbind(),
            FastKey::Tuple(items) => {
                let py_items: Vec<Py<PyAny>> = items.iter().map(|e| e.to_py(py)).collect();
                PyTuple::new(py, py_items).unwrap().into_any().unbind()
            }
            FastKey::Py(obj) => obj.clone_ref(py),
        }
    }

    #[inline]
    pub(crate) fn clone_with_py(&self, py: Python<'_>) -> Self {
        match self {
            FastKey::Str(s) => FastKey::Str(Arc::clone(s)),
            FastKey::Int(i) => FastKey::Int(*i),
            FastKey::Tuple(items) => {
                let cloned: Vec<FastKey> = items.iter().map(|e| e.clone_with_py(py)).collect();
                FastKey::Tuple(cloned.into_boxed_slice())
            }
            FastKey::Py(obj) => FastKey::Py(obj.clone_ref(py)),
        }
    }

    #[inline]
    pub(crate) fn into_py_drop_safe(self) -> Option<Py<PyAny>> {
        match self {
            FastKey::Py(obj) => Some(obj),
            _ => None,
        }
    }

    /// Compare two keys purely in Rust when both are exact primitive keys.
    /// Returns `Some(true/false)` if resolved purely in Rust, or `None` if
    /// Python `__eq__` must be evaluated outside the lock.
    #[inline]
    pub(crate) fn fast_eq(&self, other: &FastKey) -> Option<bool> {
        match (self, other) {
            (FastKey::Str(a), FastKey::Str(b)) => Some(a == b),
            (FastKey::Int(a), FastKey::Int(b)) => Some(a == b),
            (FastKey::Tuple(a), FastKey::Tuple(b)) => {
                if a.len() != b.len() {
                    return Some(false);
                }
                for (ea, eb) in a.iter().zip(b.iter()) {
                    match ea.fast_eq(eb) {
                        Some(true) => {}
                        Some(false) => return Some(false),
                        None => return None,
                    }
                }
                Some(true)
            }
            (FastKey::Str(_), FastKey::Int(_))
            | (FastKey::Int(_), FastKey::Str(_))
            | (FastKey::Tuple(_), FastKey::Str(_))
            | (FastKey::Str(_), FastKey::Tuple(_))
            | (FastKey::Tuple(_), FastKey::Int(_))
            | (FastKey::Int(_), FastKey::Tuple(_)) => Some(false),
            _ => None,
        }
    }
}

/// Cache-line padded shard storing `py_hash -> Vec<(FastKey, StoredVal)>` buckets.
///
/// Keying buckets by precomputed 64-bit Python hash ensures Python's `__hash__`,
/// `__eq__`, user callbacks, and `__del__` NEVER run while a shard lock is held,
/// preventing re-entrant callback deadlocks under both GIL and No-GIL.
/// Empty shards allocate zero heap memory (`HashMap::new()`).
#[cfg_attr(any(target_arch = "aarch64", target_arch = "arm64ec"), repr(align(128)))]
#[cfg_attr(not(any(target_arch = "aarch64", target_arch = "arm64ec")), repr(align(64)))]
struct Shard {
    version: AtomicU64,
    buckets: RwLock<HashMap<u64, Vec<(FastKey, StoredVal)>>>,
}

impl Shard {
    fn new() -> Self {
        Self {
            version: AtomicU64::new(0),
            buckets: RwLock::new(HashMap::new()),
        }
    }
}

#[inline]
pub(crate) fn hash_to_shard(h: u64, mask: usize) -> usize {
    let mixed = h ^ (h >> 32) ^ (h >> 16);
    (mixed as usize) & mask
}

#[inline]
pub(crate) fn compute_py_hash(key: &Bound<'_, PyAny>) -> PyResult<u64> {
    Ok(key.hash()? as u64)
}

/// Upper bound on optimistic shard-version retries.
///
/// Rationale: When a non-primitive key triggers an out-of-lock Python `__eq__`
/// or `compute()` callback under extreme same-key contention, we intentionally
/// raise a deterministic `RuntimeError` after `DEFAULT_MAX_RETRIES` attempts
/// rather than falling back to holding a Rust lock across arbitrary Python code
/// (which would re-introduce re-entrant callback deadlocks).
const DEFAULT_MAX_RETRIES: usize = 100_000;

#[inline]
fn backoff_spin(attempt: usize) {
    if attempt < 8 {
        std::hint::spin_loop();
    } else {
        std::thread::yield_now();
    }
}

/// High-concurrency sharded hash map for Python 3.13t / 3.14t Free-Threading.
#[pyclass(frozen)]
pub struct NativeConcurrentDict {
    shards: Vec<Shard>,
    shard_mask: usize,
    len: AtomicUsize,
}

impl NativeConcurrentDict {
    fn find_matching_key_slow(
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        candidates: &[(FastKey, StoredVal)],
    ) -> PyResult<Option<usize>> {
        let target_ptr = key.as_ptr();
        for (idx, (cand_k, _)) in candidates.iter().enumerate() {
            match cand_k {
                FastKey::Py(obj) => {
                    if obj.as_ptr() == target_ptr || obj.bind(py).eq(key)? {
                        return Ok(Some(idx));
                    }
                }
                _ => {
                    let cand_py = cand_k.to_py(py);
                    if cand_py.bind(py).eq(key)? {
                        return Ok(Some(idx));
                    }
                }
            }
        }
        Ok(None)
    }

    fn snapshot_bucket(
        py: Python<'_>,
        shard: &Shard,
        h: u64,
    ) -> (u64, Vec<(FastKey, StoredVal)>) {
        let guard = shard.buckets.read();
        let ver = shard.version.load(Ordering::Acquire);
        let cloned = match guard.get(&h) {
            Some(vec) => vec
                .iter()
                .map(|(k, v)| (k.clone_with_py(py), v.clone_with_py(py)))
                .collect(),
            None => Vec::new(),
        };
        (ver, cloned)
    }

    /// Try to locate `fkey` inside `bucket` purely in Rust.
    /// Returns `Ok(Some(idx))` on definite match, `Ok(None)` on definite miss
    /// (every entry resolved purely in Rust), or `Err(())` if any entry requires
    /// out-of-lock Python `__eq__`.
    #[inline]
    fn fast_find_in_bucket(bucket: &[(FastKey, StoredVal)], fkey: &FastKey) -> Result<Option<usize>, ()> {
        let mut saw_ambiguous = false;
        for (idx, (cand_k, _)) in bucket.iter().enumerate() {
            match cand_k.fast_eq(fkey) {
                Some(true) => return Ok(Some(idx)),
                Some(false) => {}
                None => saw_ambiguous = true,
            }
        }
        if saw_ambiguous {
            Err(())
        } else {
            Ok(None)
        }
    }

    fn keys_same_entry(a: &FastKey, b: &FastKey) -> bool {
        match (a, b) {
            (FastKey::Str(x), FastKey::Str(y)) => x == y,
            (FastKey::Int(x), FastKey::Int(y)) => x == y,
            (FastKey::Tuple(x), FastKey::Tuple(y)) => {
                x.len() == y.len()
                    && x.iter()
                        .zip(y.iter())
                        .all(|(ex, ey)| Self::keys_same_entry(ex, ey))
            }
            (FastKey::Py(x), FastKey::Py(y)) => x.as_ptr() == y.as_ptr(),
            _ => false,
        }
    }
}

#[pymethods]
impl NativeConcurrentDict {
    #[new]
    #[pyo3(signature = (num_shards = 64))]
    pub fn new(num_shards: usize) -> PyResult<Self> {
        if num_shards == 0 || !num_shards.is_power_of_two() {
            return Err(PyValueError::new_err(
                "num_shards must be a positive power of two",
            ));
        }
        let mut shards = Vec::with_capacity(num_shards);
        for _ in 0..num_shards {
            shards.push(Shard::new());
        }
        Ok(Self {
            shards,
            shard_mask: num_shards - 1,
            len: AtomicUsize::new(0),
        })
    }

    #[inline]
    pub fn num_shards(&self) -> usize {
        self.shards.len()
    }

    #[inline]
    pub fn __len__(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    #[pyo3(signature = (key, default = None))]
    pub fn get(
        &self,
        py: Python<'_>,
        key: Bound<'_, PyAny>,
        default: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let h = compute_py_hash(&key)?;
        let fkey = FastKey::from_bound(&key);
        let shard = &self.shards[hash_to_shard(h, self.shard_mask)];

        let candidates: Vec<(FastKey, StoredVal)> = {
            let guard = shard.buckets.read();
            match guard.get(&h) {
                None => return Ok(default.unwrap_or_else(|| py.None())),
                Some(bucket) => {
                    match Self::fast_find_in_bucket(bucket, &fkey) {
                        Ok(Some(idx)) => return Ok(bucket[idx].1.to_py(py)),
                        Ok(None) => return Ok(default.unwrap_or_else(|| py.None())),
                        Err(()) => {
                            let target_ptr = key.as_ptr();
                            for (k, v) in bucket.iter() {
                                if let FastKey::Py(obj) = k {
                                    if obj.as_ptr() == target_ptr {
                                        return Ok(v.to_py(py));
                                    }
                                }
                            }
                            bucket
                                .iter()
                                .map(|(k, v)| (k.clone_with_py(py), v.clone_with_py(py)))
                                .collect()
                        }
                    }
                }
            }
        };

        if let Some(idx) = Self::find_matching_key_slow(py, &key, &candidates)? {
            return Ok(candidates[idx].1.to_py(py));
        }
        Ok(default.unwrap_or_else(|| py.None()))
    }

    pub fn contains(&self, py: Python<'_>, key: Bound<'_, PyAny>) -> PyResult<bool> {
        let h = compute_py_hash(&key)?;
        let fkey = FastKey::from_bound(&key);
        let shard = &self.shards[hash_to_shard(h, self.shard_mask)];

        let candidates: Vec<(FastKey, StoredVal)> = {
            let guard = shard.buckets.read();
            match guard.get(&h) {
                None => return Ok(false),
                Some(bucket) => match Self::fast_find_in_bucket(bucket, &fkey) {
                    Ok(Some(_)) => return Ok(true),
                    Ok(None) => return Ok(false),
                    Err(()) => {
                        let target_ptr = key.as_ptr();
                        for (k, _) in bucket.iter() {
                            if let FastKey::Py(obj) = k {
                                if obj.as_ptr() == target_ptr {
                                    return Ok(true);
                                }
                            }
                        }
                        bucket
                            .iter()
                            .map(|(k, v)| (k.clone_with_py(py), v.clone_with_py(py)))
                            .collect()
                    }
                },
            }
        };

        Ok(Self::find_matching_key_slow(py, &key, &candidates)?.is_some())
    }

    pub fn set(
        &self,
        py: Python<'_>,
        key: Bound<'_, PyAny>,
        value: Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let h = compute_py_hash(&key)?;
        let fkey = FastKey::from_bound(&key);
        let sval = StoredVal::from_bound(&value);
        let shard = &self.shards[hash_to_shard(h, self.shard_mask)];

        for attempt in 0..DEFAULT_MAX_RETRIES {
            let (snap_ver, candidates) = {
                let mut guard = shard.buckets.write();
                match guard.get_mut(&h) {
                    None => {
                        guard.insert(h, vec![(fkey, sval)]);
                        shard.version.fetch_add(1, Ordering::Release);
                        self.len.fetch_add(1, Ordering::AcqRel);
                        return Ok(());
                    }
                    Some(bucket) => match Self::fast_find_in_bucket(bucket, &fkey) {
                        Ok(Some(idx)) => {
                            let old = std::mem::replace(&mut bucket[idx].1, sval);
                            shard.version.fetch_add(1, Ordering::Release);
                            drop(guard);
                            drop(old.into_py_drop_safe());
                            return Ok(());
                        }
                        Ok(None) => {
                            bucket.push((fkey, sval));
                            shard.version.fetch_add(1, Ordering::Release);
                            self.len.fetch_add(1, Ordering::AcqRel);
                            return Ok(());
                        }
                        Err(()) => {
                            let target_ptr = key.as_ptr();
                            for (k, v) in bucket.iter_mut() {
                                if let FastKey::Py(obj) = k {
                                    if obj.as_ptr() == target_ptr {
                                        let old = std::mem::replace(v, sval);
                                        shard.version.fetch_add(1, Ordering::Release);
                                        drop(guard);
                                        drop(old.into_py_drop_safe());
                                        return Ok(());
                                    }
                                }
                            }
                            let ver = shard.version.load(Ordering::Acquire);
                            let cloned = bucket
                                .iter()
                                .map(|(k, v)| (k.clone_with_py(py), v.clone_with_py(py)))
                                .collect::<Vec<_>>();
                            (ver, cloned)
                        }
                    },
                }
            };

            let matched_idx = Self::find_matching_key_slow(py, &key, &candidates)?;
            let matched_key = matched_idx.map(|i| candidates[i].0.clone_with_py(py));

            let displaced: Option<Py<PyAny>>;
            let committed = {
                let mut guard = shard.buckets.write();
                if shard.version.load(Ordering::Acquire) != snap_ver {
                    displaced = None;
                    false
                } else {
                    let bucket = guard.entry(h).or_default();
                    if let Some(ref mk) = matched_key {
                        if let Some((_, v)) =
                            bucket.iter_mut().find(|(k, _)| Self::keys_same_entry(k, mk))
                        {
                            displaced = std::mem::replace(v, sval.clone_with_py(py)).into_py_drop_safe();
                        } else {
                            bucket.push((fkey.clone_with_py(py), sval.clone_with_py(py)));
                            self.len.fetch_add(1, Ordering::AcqRel);
                            displaced = None;
                        }
                    } else {
                        bucket.push((fkey.clone_with_py(py), sval.clone_with_py(py)));
                        self.len.fetch_add(1, Ordering::AcqRel);
                        displaced = None;
                    }
                    shard.version.fetch_add(1, Ordering::Release);
                    true
                }
            };
            drop(displaced);
            if committed {
                return Ok(());
            }
            backoff_spin(attempt);
        }
        Err(PyRuntimeError::new_err(
            "NativeConcurrentDict.set() exceeded max retries under extreme contention",
        ))
    }

    /// Insert `(key, value)` only if `key` is absent. Returns `True` if inserted, `False` otherwise.
    pub fn put_if_absent(
        &self,
        py: Python<'_>,
        key: Bound<'_, PyAny>,
        value: Bound<'_, PyAny>,
    ) -> PyResult<bool> {
        let h = compute_py_hash(&key)?;
        let fkey = FastKey::from_bound(&key);
        let sval = StoredVal::from_bound(&value);
        let shard = &self.shards[hash_to_shard(h, self.shard_mask)];

        for attempt in 0..DEFAULT_MAX_RETRIES {
            let (snap_ver, candidates) = {
                let mut guard = shard.buckets.write();
                match guard.get_mut(&h) {
                    None => {
                        guard.insert(h, vec![(fkey, sval)]);
                        shard.version.fetch_add(1, Ordering::Release);
                        self.len.fetch_add(1, Ordering::AcqRel);
                        return Ok(true);
                    }
                    Some(bucket) => match Self::fast_find_in_bucket(bucket, &fkey) {
                        Ok(Some(_)) => return Ok(false),
                        Ok(None) => {
                            bucket.push((fkey, sval));
                            shard.version.fetch_add(1, Ordering::Release);
                            self.len.fetch_add(1, Ordering::AcqRel);
                            return Ok(true);
                        }
                        Err(()) => {
                            let target_ptr = key.as_ptr();
                            if bucket.iter().any(|(k, _)| {
                                matches!(k, FastKey::Py(obj) if obj.as_ptr() == target_ptr)
                            }) {
                                return Ok(false);
                            }
                            let ver = shard.version.load(Ordering::Acquire);
                            let cloned = bucket
                                .iter()
                                .map(|(k, v)| (k.clone_with_py(py), v.clone_with_py(py)))
                                .collect::<Vec<_>>();
                            (ver, cloned)
                        }
                    },
                }
            };

            if Self::find_matching_key_slow(py, &key, &candidates)?.is_some() {
                return Ok(false);
            }

            let committed = {
                let mut guard = shard.buckets.write();
                if shard.version.load(Ordering::Acquire) != snap_ver {
                    false
                } else {
                    guard
                        .entry(h)
                        .or_default()
                        .push((fkey.clone_with_py(py), sval.clone_with_py(py)));
                    shard.version.fetch_add(1, Ordering::Release);
                    self.len.fetch_add(1, Ordering::AcqRel);
                    true
                }
            };
            if committed {
                return Ok(true);
            }
            backoff_spin(attempt);
        }
        Err(PyRuntimeError::new_err(
            "NativeConcurrentDict.put_if_absent() exceeded max retries under extreme contention",
        ))
    }

    /// Atomically replace value for `key` if current value equals `expected`.
    pub fn compare_and_swap(
        &self,
        py: Python<'_>,
        key: Bound<'_, PyAny>,
        expected: Bound<'_, PyAny>,
        new_value: Bound<'_, PyAny>,
    ) -> PyResult<bool> {
        let h = compute_py_hash(&key)?;
        let new_sval = StoredVal::from_bound(&new_value);
        let shard = &self.shards[hash_to_shard(h, self.shard_mask)];

        for attempt in 0..DEFAULT_MAX_RETRIES {
            let (snap_ver, candidates) = Self::snapshot_bucket(py, shard, h);
            let Some(idx) = Self::find_matching_key_slow(py, &key, &candidates)? else {
                return Ok(false);
            };
            let cand_k = &candidates[idx].0;
            let cand_v_py = candidates[idx].1.to_py(py);
            let val_matches =
                cand_v_py.as_ptr() == expected.as_ptr() || cand_v_py.bind(py).eq(&expected)?;
            if !val_matches {
                return Ok(false);
            }

            let mut displaced: Option<Py<PyAny>> = None;
            let outcome = {
                let mut guard = shard.buckets.write();
                if shard.version.load(Ordering::Acquire) != snap_ver {
                    None
                } else if let Some(bucket) = guard.get_mut(&h) {
                    if let Some((_, v)) = bucket
                        .iter_mut()
                        .find(|(k, _)| Self::keys_same_entry(k, cand_k))
                    {
                        displaced = std::mem::replace(v, new_sval.clone_with_py(py)).into_py_drop_safe();
                        shard.version.fetch_add(1, Ordering::Release);
                        Some(true)
                    } else {
                        Some(false)
                    }
                } else {
                    Some(false)
                }
            };
            drop(displaced);
            if let Some(res) = outcome {
                return Ok(res);
            }
            backoff_spin(attempt);
        }
        Err(PyRuntimeError::new_err(
            "NativeConcurrentDict.compare_and_swap() exceeded max retries under extreme contention",
        ))
    }

    /// Atomically compute a new value for `key` via `fn(current_or_missing)` using
    /// optimistic shard-version validation (user `fn` runs outside all Rust locks,
    /// preventing re-entrant callback deadlocks).
    #[pyo3(signature = (key, func, remove_sentinel = None, max_retries = 10000, missing_sentinel = None))]
    pub fn compute(
        &self,
        py: Python<'_>,
        key: Bound<'_, PyAny>,
        func: Bound<'_, PyAny>,
        remove_sentinel: Option<Bound<'_, PyAny>>,
        max_retries: usize,
        missing_sentinel: Option<Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let h = compute_py_hash(&key)?;
        let fkey = FastKey::from_bound(&key);
        let shard = &self.shards[hash_to_shard(h, self.shard_mask)];
        let sentinel_ptr = remove_sentinel.as_ref().map(|s| s.as_ptr());

        for attempt in 0..max_retries {
            let (snap_ver, candidates) = Self::snapshot_bucket(py, shard, h);
            let matched = match Self::fast_find_in_bucket(&candidates, &fkey) {
                Ok(m) => m,
                Err(()) => Self::find_matching_key_slow(py, &key, &candidates)?,
            };
            let current_arg = match matched {
                Some(idx) => candidates[idx].1.to_py(py),
                None => missing_sentinel
                    .as_ref()
                    .map(|m| m.clone().unbind())
                    .unwrap_or_else(|| py.None()),
            };
            let matched_k = matched.map(|idx| candidates[idx].0.clone_with_py(py));

            // Run user callback strictly outside ALL Rust locks.
            let computed = func.call1((current_arg,))?;
            let is_remove = sentinel_ptr
                .map(|sp| computed.as_ptr() == sp)
                .unwrap_or(false);

            let mut displaced: Vec<Py<PyAny>> = Vec::new();
            let committed = {
                let mut guard = shard.buckets.write();
                if shard.version.load(Ordering::Acquire) != snap_ver {
                    false
                } else {
                    if is_remove {
                        if let Some(ref mk) = matched_k {
                            if let Some(bucket) = guard.get_mut(&h) {
                                if let Some(pos) =
                                    bucket.iter().position(|(k, _)| Self::keys_same_entry(k, mk))
                                {
                                    let (old_k, old_v) = bucket.swap_remove(pos);
                                    if let Some(pk) = old_k.into_py_drop_safe() {
                                        displaced.push(pk);
                                    }
                                    if let Some(pv) = old_v.into_py_drop_safe() {
                                        displaced.push(pv);
                                    }
                                    if bucket.is_empty() {
                                        guard.remove(&h);
                                    }
                                    self.len.fetch_sub(1, Ordering::AcqRel);
                                    shard.version.fetch_add(1, Ordering::Release);
                                }
                            }
                        }
                    } else if let Some(ref mk) = matched_k {
                        if let Some(bucket) = guard.get_mut(&h) {
                            if let Some((_, v)) =
                                bucket.iter_mut().find(|(k, _)| Self::keys_same_entry(k, mk))
                            {
                                let new_sv = StoredVal::from_bound(&computed);
                                if let Some(pv) = std::mem::replace(v, new_sv).into_py_drop_safe() {
                                    displaced.push(pv);
                                }
                                shard.version.fetch_add(1, Ordering::Release);
                            }
                        }
                    } else {
                        guard.entry(h).or_default().push((
                            fkey.clone_with_py(py),
                            StoredVal::from_bound(&computed),
                        ));
                        self.len.fetch_add(1, Ordering::AcqRel);
                        shard.version.fetch_add(1, Ordering::Release);
                    }
                    true
                }
            };
            drop(displaced);
            if committed {
                return Ok(if is_remove { py.None() } else { computed.unbind() });
            }
            backoff_spin(attempt);
        }

        Err(PyRuntimeError::new_err(
            "NativeConcurrentDict.compute() exceeded max_retries under extreme contention",
        ))
    }

    /// Delete and return value for `key`. Raises KeyError if missing and `has_default` is false.
    #[pyo3(signature = (key, default = None, has_default = false))]
    pub fn pop(
        &self,
        py: Python<'_>,
        key: Bound<'_, PyAny>,
        default: Option<Py<PyAny>>,
        has_default: bool,
    ) -> PyResult<Py<PyAny>> {
        let h = compute_py_hash(&key)?;
        let fkey = FastKey::from_bound(&key);
        let shard = &self.shards[hash_to_shard(h, self.shard_mask)];

        for attempt in 0..DEFAULT_MAX_RETRIES {
            let mut fast_res: Option<Py<PyAny>> = None;
            let mut fast_missing = false;
            {
                let mut guard = shard.buckets.write();
                if let Some(bucket) = guard.get_mut(&h) {
                    match Self::fast_find_in_bucket(bucket, &fkey) {
                        Ok(Some(pos)) => {
                            let (old_k, old_v) = bucket.swap_remove(pos);
                            if bucket.is_empty() {
                                guard.remove(&h);
                            }
                            self.len.fetch_sub(1, Ordering::AcqRel);
                            shard.version.fetch_add(1, Ordering::Release);
                            drop(guard);
                            drop(old_k.into_py_drop_safe());
                            fast_res = Some(old_v.to_py(py));
                        }
                        Ok(None) => {
                            fast_missing = true;
                        }
                        Err(()) => {}
                    }
                } else {
                    fast_missing = true;
                }
            }
            if let Some(val) = fast_res {
                return Ok(val);
            }
            if fast_missing {
                if has_default {
                    return Ok(default.unwrap_or_else(|| py.None()));
                }
                return Err(PyKeyError::new_err(key.unbind()));
            }

            let (snap_ver, candidates) = Self::snapshot_bucket(py, shard, h);
            let Some(idx) = Self::find_matching_key_slow(py, &key, &candidates)? else {
                if has_default {
                    return Ok(default.unwrap_or_else(|| py.None()));
                }
                return Err(PyKeyError::new_err(key.unbind()));
            };
            let target_k = &candidates[idx].0;

            let mut dropped_key: Option<Py<PyAny>> = None;
            let removed_val = {
                let mut guard = shard.buckets.write();
                if shard.version.load(Ordering::Acquire) != snap_ver {
                    None
                } else if let Some(bucket) = guard.get_mut(&h) {
                    if let Some(pos) = bucket
                        .iter()
                        .position(|(k, _)| Self::keys_same_entry(k, target_k))
                    {
                        let (old_k, old_v) = bucket.swap_remove(pos);
                        dropped_key = old_k.into_py_drop_safe();
                        if bucket.is_empty() {
                            guard.remove(&h);
                        }
                        self.len.fetch_sub(1, Ordering::AcqRel);
                        shard.version.fetch_add(1, Ordering::Release);
                        Some(old_v.to_py(py))
                    } else {
                        None
                    }
                } else {
                    None
                }
            };
            drop(dropped_key);
            if let Some(val) = removed_val {
                return Ok(val);
            }
            backoff_spin(attempt);
        }
        Err(PyRuntimeError::new_err(
            "NativeConcurrentDict.pop() exceeded max retries under extreme contention",
        ))
    }

    /// Batch lookup amortizing the Python↔Rust boundary to a single call.
    #[pyo3(signature = (keys, default = None))]
    pub fn get_many(
        &self,
        py: Python<'_>,
        keys: Bound<'_, PyAny>,
        default: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyList>> {
        let mut out: Vec<Py<PyAny>> = Vec::new();
        for item in keys.try_iter()? {
            let k = item?;
            let def = default.as_ref().map(|d| d.clone_ref(py));
            out.push(self.get(py, k, def)?);
        }
        Ok(PyList::new(py, out)?.unbind())
    }

    /// Batch insert/update from a Python dict or iterable of `(key, value)` pairs.
    pub fn put_many(&self, py: Python<'_>, items: Bound<'_, PyAny>) -> PyResult<usize> {
        let mut count = 0usize;
        if let Ok(d) = items.cast::<PyDict>() {
            for (k, v) in d.iter() {
                self.set(py, k, v)?;
                count += 1;
            }
        } else {
            for pair in items.try_iter()? {
                let p = pair?;
                let (k, v): (Bound<'_, PyAny>, Bound<'_, PyAny>) = p.extract()?;
                self.set(py, k, v)?;
                count += 1;
            }
        }
        Ok(count)
    }

    /// Batch delete keys; returns the count of keys actually removed.
    pub fn delete_many(&self, py: Python<'_>, keys: Bound<'_, PyAny>) -> PyResult<usize> {
        let sentinel = PyTuple::empty(py).into_any().unbind();
        let sentinel_ptr = sentinel.as_ptr();
        let mut removed = 0usize;
        for item in keys.try_iter()? {
            let k = item?;
            let res = self.pop(py, k, Some(sentinel.clone_ref(py)), true)?;
            if res.as_ptr() != sentinel_ptr {
                removed += 1;
            }
        }
        Ok(removed)
    }

    pub fn clear(&self) {
        let mut drained: Vec<Py<PyAny>> = Vec::new();
        for shard in &self.shards {
            let mut guard = shard.buckets.write();
            if !guard.is_empty() {
                let mut removed_count = 0usize;
                for (_, bucket) in guard.drain() {
                    removed_count += bucket.len();
                    for (k, v) in bucket {
                        if let Some(pk) = k.into_py_drop_safe() {
                            drained.push(pk);
                        }
                        if let Some(pv) = v.into_py_drop_safe() {
                            drained.push(pv);
                        }
                    }
                }
                if guard.capacity() > 64 {
                    guard.shrink_to(64);
                }
                self.len.fetch_sub(removed_count, Ordering::AcqRel);
                shard.version.fetch_add(1, Ordering::Release);
            }
        }
        drop(drained);
    }

    pub fn __contains__(&self, py: Python<'_>, key: Bound<'_, PyAny>) -> PyResult<bool> {
        self.contains(py, key)
    }

    pub fn __getitem__(&self, py: Python<'_>, key: Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let sentinel = PyTuple::empty(py).into_any().unbind();
        let sentinel_ptr = sentinel.as_ptr();
        let res = self.get(py, key.clone(), Some(sentinel))?;
        if res.as_ptr() == sentinel_ptr {
            return Err(PyKeyError::new_err(key.unbind()));
        }
        Ok(res)
    }

    pub fn __setitem__(
        &self,
        py: Python<'_>,
        key: Bound<'_, PyAny>,
        value: Bound<'_, PyAny>,
    ) -> PyResult<()> {
        self.set(py, key, value)
    }

    pub fn __delitem__(&self, py: Python<'_>, key: Bound<'_, PyAny>) -> PyResult<()> {
        let _ = self.pop(py, key, None, false)?;
        Ok(())
    }

    /// Return a shallow Python `dict` snapshot across all shards (acquiring one shard lock at a time).
    pub fn snapshot(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        let mut entries: Vec<(Py<PyAny>, Py<PyAny>)> = Vec::with_capacity(self.__len__());
        for shard in &self.shards {
            let guard = shard.buckets.read();
            for bucket in guard.values() {
                for (k, v) in bucket {
                    entries.push((k.to_py(py), v.to_py(py)));
                }
            }
        }
        let dict = PyDict::new(py);
        for (k, v) in entries {
            dict.set_item(k, v)?;
        }
        Ok(dict.unbind())
    }

    pub fn keys_list(&self, py: Python<'_>) -> PyResult<Py<PyList>> {
        let mut keys: Vec<Py<PyAny>> = Vec::with_capacity(self.__len__());
        for shard in &self.shards {
            let guard = shard.buckets.read();
            for bucket in guard.values() {
                for (k, _) in bucket {
                    keys.push(k.to_py(py));
                }
            }
        }
        Ok(PyList::new(py, keys)?.unbind())
    }

    pub fn values_list(&self, py: Python<'_>) -> PyResult<Py<PyList>> {
        let mut vals: Vec<Py<PyAny>> = Vec::with_capacity(self.__len__());
        for shard in &self.shards {
            let guard = shard.buckets.read();
            for bucket in guard.values() {
                for (_, v) in bucket {
                    vals.push(v.to_py(py));
                }
            }
        }
        Ok(PyList::new(py, vals)?.unbind())
    }

    pub fn items_list(&self, py: Python<'_>) -> PyResult<Py<PyList>> {
        let mut pairs: Vec<Py<PyTuple>> = Vec::with_capacity(self.__len__());
        for shard in &self.shards {
            let guard = shard.buckets.read();
            for bucket in guard.values() {
                for (k, v) in bucket {
                    pairs.push(PyTuple::new(py, [k.to_py(py), v.to_py(py)])?.unbind());
                }
            }
        }
        Ok(PyList::new(py, pairs)?.unbind())
    }
}
