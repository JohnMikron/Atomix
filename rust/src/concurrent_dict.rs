use parking_lot::RwLock;
use pyo3::exceptions::{PyKeyError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyTuple};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// Cache-line padded shard storing `py_hash -> Vec<(key, value)>` buckets.
///
/// Keying buckets by precomputed 64-bit Python hash ensures Python's `__hash__`,
/// `__eq__`, user callbacks, and `__del__` NEVER run while a shard lock is held,
/// guaranteeing mathematical deadlock freedom under both GIL and No-GIL.
#[repr(align(64))]
struct Shard {
    version: AtomicU64,
    buckets: RwLock<HashMap<u64, Vec<(Py<PyAny>, Py<PyAny>)>>>,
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
fn hash_to_shard(h: u64, mask: usize) -> usize {
    // Mix upper and lower 32 bits to spread sequential integer hashes across shards.
    let mixed = h ^ (h >> 32) ^ (h >> 16);
    (mixed as usize) & mask
}

#[inline]
fn compute_py_hash(key: &Bound<'_, PyAny>) -> PyResult<u64> {
    Ok(key.hash()? as u64)
}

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
    fn find_matching_key_ptr(
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        candidates: &[(Py<PyAny>, Py<PyAny>)],
    ) -> PyResult<Option<usize>> {
        let target_ptr = key.as_ptr();
        for (idx, (cand_k, _)) in candidates.iter().enumerate() {
            if cand_k.as_ptr() == target_ptr || cand_k.bind(py).eq(key)? {
                return Ok(Some(idx));
            }
        }
        Ok(None)
    }

    fn snapshot_bucket(
        py: Python<'_>,
        shard: &Shard,
        h: u64,
    ) -> (u64, Vec<(Py<PyAny>, Py<PyAny>)>) {
        let guard = shard.buckets.read();
        let ver = shard.version.load(Ordering::Acquire);
        let cloned = match guard.get(&h) {
            Some(vec) => vec
                .iter()
                .map(|(k, v)| (k.clone_ref(py), v.clone_ref(py)))
                .collect(),
            None => Vec::new(),
        };
        (ver, cloned)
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

    pub fn get(
        &self,
        py: Python<'_>,
        key: Bound<'_, PyAny>,
        default: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let h = compute_py_hash(&key)?;
        let shard = &self.shards[hash_to_shard(h, self.shard_mask)];

        // Fast path: check empty or exact pointer match under read lock.
        let candidates: Vec<(Py<PyAny>, Py<PyAny>)> = {
            let guard = shard.buckets.read();
            match guard.get(&h) {
                None => return Ok(default.unwrap_or_else(|| py.None())),
                Some(bucket) => {
                    let target_ptr = key.as_ptr();
                    for (k, v) in bucket.iter() {
                        if k.as_ptr() == target_ptr {
                            return Ok(v.clone_ref(py));
                        }
                    }
                    bucket
                        .iter()
                        .map(|(k, v)| (k.clone_ref(py), v.clone_ref(py)))
                        .collect()
                }
            }
        };

        // Evaluate Python `__eq__` strictly outside lock.
        if let Some(idx) = Self::find_matching_key_ptr(py, &key, &candidates)? {
            return Ok(candidates[idx].1.clone_ref(py));
        }
        Ok(default.unwrap_or_else(|| py.None()))
    }

    pub fn contains(&self, py: Python<'_>, key: Bound<'_, PyAny>) -> PyResult<bool> {
        let h = compute_py_hash(&key)?;
        let shard = &self.shards[hash_to_shard(h, self.shard_mask)];

        let candidates: Vec<(Py<PyAny>, Py<PyAny>)> = {
            let guard = shard.buckets.read();
            match guard.get(&h) {
                None => return Ok(false),
                Some(bucket) => {
                    let target_ptr = key.as_ptr();
                    for (k, _) in bucket.iter() {
                        if k.as_ptr() == target_ptr {
                            return Ok(true);
                        }
                    }
                    bucket
                        .iter()
                        .map(|(k, v)| (k.clone_ref(py), v.clone_ref(py)))
                        .collect()
                }
            }
        };

        Ok(Self::find_matching_key_ptr(py, &key, &candidates)?.is_some())
    }

    pub fn set(
        &self,
        py: Python<'_>,
        key: Bound<'_, PyAny>,
        value: Py<PyAny>,
    ) -> PyResult<()> {
        let h = compute_py_hash(&key)?;
        let shard = &self.shards[hash_to_shard(h, self.shard_mask)];

        for attempt in 0..DEFAULT_MAX_RETRIES {
            let (snap_ver, candidates) = {
                let mut guard = shard.buckets.write();
                match guard.get_mut(&h) {
                    None => {
                        guard.insert(h, vec![(key.unbind(), value)]);
                        shard.version.fetch_add(1, Ordering::Release);
                        self.len.fetch_add(1, Ordering::AcqRel);
                        return Ok(());
                    }
                    Some(bucket) => {
                        let target_ptr = key.as_ptr();
                        for (k, v) in bucket.iter_mut() {
                            if k.as_ptr() == target_ptr {
                                let old = std::mem::replace(v, value);
                                shard.version.fetch_add(1, Ordering::Release);
                                drop(guard);
                                drop(old);
                                return Ok(());
                            }
                        }
                        let ver = shard.version.load(Ordering::Acquire);
                        let cloned = bucket
                            .iter()
                            .map(|(k, v)| (k.clone_ref(py), v.clone_ref(py)))
                            .collect::<Vec<_>>();
                        (ver, cloned)
                    }
                }
            };

            let matched_idx = Self::find_matching_key_ptr(py, &key, &candidates)?;
            let matched_key_ptr = matched_idx.map(|i| candidates[i].0.as_ptr());

            let displaced: Option<Py<PyAny>>;
            let committed = {
                let mut guard = shard.buckets.write();
                if shard.version.load(Ordering::Acquire) != snap_ver {
                    displaced = None;
                    false
                } else {
                    let bucket = guard.entry(h).or_default();
                    if let Some(target_ptr) = matched_key_ptr {
                        if let Some((_, v)) =
                            bucket.iter_mut().find(|(k, _)| k.as_ptr() == target_ptr)
                        {
                            displaced = Some(std::mem::replace(v, value.clone_ref(py)));
                        } else {
                            bucket.push((key.clone().unbind(), value.clone_ref(py)));
                            self.len.fetch_add(1, Ordering::AcqRel);
                            displaced = None;
                        }
                    } else {
                        bucket.push((key.clone().unbind(), value.clone_ref(py)));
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
        value: Py<PyAny>,
    ) -> PyResult<bool> {
        let h = compute_py_hash(&key)?;
        let shard = &self.shards[hash_to_shard(h, self.shard_mask)];

        for attempt in 0..DEFAULT_MAX_RETRIES {
            let (snap_ver, candidates) = {
                let mut guard = shard.buckets.write();
                match guard.get(&h) {
                    None => {
                        guard.insert(h, vec![(key.unbind(), value)]);
                        shard.version.fetch_add(1, Ordering::Release);
                        self.len.fetch_add(1, Ordering::AcqRel);
                        return Ok(true);
                    }
                    Some(bucket) => {
                        let target_ptr = key.as_ptr();
                        if bucket.iter().any(|(k, _)| k.as_ptr() == target_ptr) {
                            return Ok(false);
                        }
                        let ver = shard.version.load(Ordering::Acquire);
                        let cloned = bucket
                            .iter()
                            .map(|(k, v)| (k.clone_ref(py), v.clone_ref(py)))
                            .collect::<Vec<_>>();
                        (ver, cloned)
                    }
                }
            };

            if Self::find_matching_key_ptr(py, &key, &candidates)?.is_some() {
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
                        .push((key.clone().unbind(), value.clone_ref(py)));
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
        new_value: Py<PyAny>,
    ) -> PyResult<bool> {
        let h = compute_py_hash(&key)?;
        let shard = &self.shards[hash_to_shard(h, self.shard_mask)];

        for attempt in 0..DEFAULT_MAX_RETRIES {
            let (snap_ver, candidates) = Self::snapshot_bucket(py, shard, h);
            let Some(idx) = Self::find_matching_key_ptr(py, &key, &candidates)? else {
                return Ok(false);
            };
            let (ref cand_k, ref cand_v) = candidates[idx];
            let val_matches = cand_v.as_ptr() == expected.as_ptr()
                || cand_v.bind(py).eq(&expected)?;
            if !val_matches {
                return Ok(false);
            }

            let target_k_ptr = cand_k.as_ptr();
            let target_v_ptr = cand_v.as_ptr();
            let mut displaced: Option<Py<PyAny>> = None;

            let outcome = {
                let mut guard = shard.buckets.write();
                if shard.version.load(Ordering::Acquire) != snap_ver {
                    None
                } else if let Some(bucket) = guard.get_mut(&h) {
                    if let Some((_, v)) = bucket
                        .iter_mut()
                        .find(|(k, v)| k.as_ptr() == target_k_ptr && v.as_ptr() == target_v_ptr)
                    {
                        displaced = Some(std::mem::replace(v, new_value.clone_ref(py)));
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
    /// optimistic shard-version validation (user `fn` runs outside all Rust locks).
    ///
    /// When `missing_sentinel` is provided, absent keys pass `missing_sentinel` to
    /// `func` instead of `None`, allowing callers to distinguish absent keys from
    /// keys legitimately mapped to `None` without TOCTOU races.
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
        let shard = &self.shards[hash_to_shard(h, self.shard_mask)];
        let sentinel_ptr = remove_sentinel.as_ref().map(|s| s.as_ptr());

        for attempt in 0..max_retries {
            let (snap_ver, candidates) = Self::snapshot_bucket(py, shard, h);
            let matched = Self::find_matching_key_ptr(py, &key, &candidates)?;
            let current_arg = match matched {
                Some(idx) => candidates[idx].1.clone_ref(py),
                None => missing_sentinel
                    .as_ref()
                    .map(|m| m.clone().unbind())
                    .unwrap_or_else(|| py.None()),
            };
            let matched_k_ptr = matched.map(|idx| candidates[idx].0.as_ptr());

            // Run user callback outside ALL locks!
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
                        if let Some(k_ptr) = matched_k_ptr {
                            if let Some(bucket) = guard.get_mut(&h) {
                                if let Some(pos) =
                                    bucket.iter().position(|(k, _)| k.as_ptr() == k_ptr)
                                {
                                    let (old_k, old_v) = bucket.swap_remove(pos);
                                    displaced.push(old_k);
                                    displaced.push(old_v);
                                    if bucket.is_empty() {
                                        guard.remove(&h);
                                    }
                                    self.len.fetch_sub(1, Ordering::AcqRel);
                                    shard.version.fetch_add(1, Ordering::Release);
                                }
                            }
                        }
                    } else if let Some(k_ptr) = matched_k_ptr {
                        if let Some(bucket) = guard.get_mut(&h) {
                            if let Some((_, v)) =
                                bucket.iter_mut().find(|(k, _)| k.as_ptr() == k_ptr)
                            {
                                displaced.push(std::mem::replace(v, computed.clone().unbind()));
                                shard.version.fetch_add(1, Ordering::Release);
                            }
                        }
                    } else {
                        guard
                            .entry(h)
                            .or_default()
                            .push((key.clone().unbind(), computed.clone().unbind()));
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
        let shard = &self.shards[hash_to_shard(h, self.shard_mask)];

        for attempt in 0..DEFAULT_MAX_RETRIES {
            let (snap_ver, candidates) = Self::snapshot_bucket(py, shard, h);
            let Some(idx) = Self::find_matching_key_ptr(py, &key, &candidates)? else {
                if has_default {
                    return Ok(default.unwrap_or_else(|| py.None()));
                }
                return Err(PyKeyError::new_err(key.unbind()));
            };
            let target_k_ptr = candidates[idx].0.as_ptr();

            let mut dropped_key: Option<Py<PyAny>> = None;
            let removed_val = {
                let mut guard = shard.buckets.write();
                if shard.version.load(Ordering::Acquire) != snap_ver {
                    None
                } else if let Some(bucket) = guard.get_mut(&h) {
                    if let Some(pos) = bucket.iter().position(|(k, _)| k.as_ptr() == target_k_ptr)
                    {
                        let (old_k, old_v) = bucket.swap_remove(pos);
                        dropped_key = Some(old_k);
                        if bucket.is_empty() {
                            guard.remove(&h);
                        }
                        self.len.fetch_sub(1, Ordering::AcqRel);
                        shard.version.fetch_add(1, Ordering::Release);
                        Some(old_v)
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

    pub fn clear(&self) {
        let mut drained: Vec<(Py<PyAny>, Py<PyAny>)> = Vec::new();
        for shard in &self.shards {
            let mut guard = shard.buckets.write();
            if !guard.is_empty() {
                let mut removed_count = 0usize;
                for (_, bucket) in guard.drain() {
                    removed_count += bucket.len();
                    drained.extend(bucket);
                }
                self.len.fetch_sub(removed_count, Ordering::AcqRel);
                shard.version.fetch_add(1, Ordering::Release);
            }
        }
        // Drop all drained keys/values outside shard locks.
        drop(drained);
    }

    /// Return a shallow Python `dict` snapshot across all shards (acquiring one shard lock at a time).
    pub fn snapshot(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        let mut entries: Vec<(Py<PyAny>, Py<PyAny>)> = Vec::with_capacity(self.__len__());
        for shard in &self.shards {
            let guard = shard.buckets.read();
            for bucket in guard.values() {
                for (k, v) in bucket {
                    entries.push((k.clone_ref(py), v.clone_ref(py)));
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
                    keys.push(k.clone_ref(py));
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
                    vals.push(v.clone_ref(py));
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
                    pairs.push(PyTuple::new(py, [k.clone_ref(py), v.clone_ref(py)])?.unbind());
                }
            }
        }
        Ok(PyList::new(py, pairs)?.unbind())
    }
}
