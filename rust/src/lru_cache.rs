use crate::concurrent_dict::{compute_py_hash, hash_to_shard, FastKey, StoredVal};
use parking_lot::{Condvar, Mutex, RwLock};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq, Eq)]
enum EvictionPolicy {
    Sieve,
    Lru,
}

struct Node {
    hash: u64,
    key: FastKey,
    value: StoredVal,
    expires_at: Option<Instant>,
    ttl_duration: Option<Duration>,
    visited: AtomicBool,
    prev: Option<usize>,
    next: Option<usize>,
}

struct InflightGate {
    done: Mutex<bool>,
    cond: Condvar,
}

impl InflightGate {
    fn new() -> Self {
        Self {
            done: Mutex::new(false),
            cond: Condvar::new(),
        }
    }

    fn wait(&self) {
        let mut done = self.done.lock();
        while !*done {
            self.cond.wait(&mut done);
        }
    }

    fn notify_all(&self) {
        let mut done = self.done.lock();
        *done = true;
        self.cond.notify_all();
    }
}

struct ShardInner {
    capacity: usize,
    policy: EvictionPolicy,
    tti_enabled: bool,
    /// Arena of doubly-linked list nodes (zero raw pointers, `#![forbid(unsafe_code)]`).
    nodes: Vec<Option<Node>>,
    free_list: Vec<usize>,
    /// `py_hash -> Vec<slot_idx>`
    index: HashMap<u64, Vec<usize>>,
    head: Option<usize>,
    tail: Option<usize>,
    hand: Option<usize>,
    len: usize,
    /// Singleflight map: `py_hash -> Vec<(FastKey, Arc<InflightGate>)>`
    inflight: HashMap<u64, Vec<(FastKey, Arc<InflightGate>)>>,
}

impl ShardInner {
    fn new(capacity: usize, policy: EvictionPolicy, tti_enabled: bool) -> Self {
        Self {
            capacity,
            policy,
            tti_enabled,
            nodes: Vec::new(),
            free_list: Vec::new(),
            index: HashMap::new(),
            head: None,
            tail: None,
            hand: None,
            len: 0,
            inflight: HashMap::new(),
        }
    }

    #[inline]
    fn fast_find_slot(&self, h: u64, fkey: &FastKey) -> Result<Option<usize>, Vec<usize>> {
        let Some(slots) = self.index.get(&h) else {
            return Ok(None);
        };
        let mut saw_ambiguous = false;
        for &slot in slots {
            if let Some(ref node) = self.nodes[slot] {
                match node.key.fast_eq(fkey) {
                    Some(true) => return Ok(Some(slot)),
                    Some(false) => {}
                    None => saw_ambiguous = true,
                }
            }
        }
        if saw_ambiguous {
            Err(slots.clone())
        } else {
            Ok(None)
        }
    }

    #[inline]
    fn unlink(&mut self, idx: usize) {
        let (prev, next) = {
            let n = self.nodes[idx].as_ref().expect("valid node");
            (n.prev, n.next)
        };
        if let Some(p) = prev {
            if let Some(ref mut pn) = self.nodes[p] {
                pn.next = next;
            }
        } else {
            self.head = next;
        }
        if let Some(nx) = next {
            if let Some(ref mut nn) = self.nodes[nx] {
                nn.prev = prev;
            }
        } else {
            self.tail = prev;
        }
        if self.hand == Some(idx) {
            self.hand = prev;
        }
        if let Some(ref mut n) = self.nodes[idx] {
            n.prev = None;
            n.next = None;
        }
    }

    #[inline]
    fn push_front(&mut self, idx: usize) {
        let old_head = self.head;
        if let Some(ref mut n) = self.nodes[idx] {
            n.prev = None;
            n.next = old_head;
        }
        if let Some(oh) = old_head {
            if let Some(ref mut ohn) = self.nodes[oh] {
                ohn.prev = Some(idx);
            }
        } else {
            self.tail = Some(idx);
        }
        self.head = Some(idx);
    }

    #[inline]
    fn move_to_front(&mut self, idx: usize) {
        if self.head == Some(idx) {
            return;
        }
        self.unlink(idx);
        self.push_front(idx);
    }

    fn remove_slot(&mut self, idx: usize, to_drop: &mut Vec<Py<PyAny>>) {
        self.unlink(idx);
        let node = self.nodes[idx].take().expect("valid slot");
        if let Some(bucket) = self.index.get_mut(&node.hash) {
            if let Some(pos) = bucket.iter().position(|&s| s == idx) {
                bucket.swap_remove(pos);
            }
            if bucket.is_empty() {
                self.index.remove(&node.hash);
            }
        }
        self.len -= 1;
        self.free_list.push(idx);
        if let Some(pk) = node.key.into_py_drop_safe() {
            to_drop.push(pk);
        }
        if let Some(pv) = node.value.into_py_drop_safe() {
            to_drop.push(pv);
        }
    }

    fn purge_expired_locked(&mut self, now: Instant, to_drop: &mut Vec<Py<PyAny>>) -> u64 {
        let mut expired_slots: Vec<usize> = Vec::new();
        let mut cur = self.tail;
        while let Some(idx) = cur {
            let (prev, is_exp) = match self.nodes[idx] {
                Some(ref n) => (n.prev, n.expires_at.is_some_and(|exp| now >= exp)),
                None => break,
            };
            if is_exp {
                expired_slots.push(idx);
            }
            cur = prev;
        }
        let count = expired_slots.len() as u64;
        for idx in expired_slots {
            self.remove_slot(idx, to_drop);
        }
        count
    }

    fn evict_one_locked(&mut self, to_drop: &mut Vec<Py<PyAny>>) -> bool {
        if self.len == 0 {
            return false;
        }
        match self.policy {
            EvictionPolicy::Lru => {
                if let Some(t) = self.tail {
                    self.remove_slot(t, to_drop);
                    return true;
                }
                false
            }
            EvictionPolicy::Sieve => {
                let mut cursor = self.hand.or(self.tail);
                loop {
                    let Some(idx) = cursor else {
                        cursor = self.tail;
                        if cursor.is_none() {
                            return false;
                        }
                        continue;
                    };
                    let (visited, prev) = match self.nodes[idx] {
                        Some(ref n) => (n.visited.load(Ordering::Relaxed), n.prev),
                        None => return false,
                    };
                    if visited {
                        if let Some(ref n) = self.nodes[idx] {
                            n.visited.store(false, Ordering::Relaxed);
                        }
                        cursor = prev.or(self.tail);
                    } else {
                        self.hand = prev;
                        self.remove_slot(idx, to_drop);
                        return true;
                    }
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn insert_new(
        &mut self,
        h: u64,
        key: FastKey,
        value: StoredVal,
        expires_at: Option<Instant>,
        ttl_duration: Option<Duration>,
        now: Option<Instant>,
        to_drop: &mut Vec<Py<PyAny>>,
    ) -> (u64, bool) {
        let mut expired = 0u64;
        let mut evicted = false;
        if self.len >= self.capacity {
            if let Some(now_t) = now {
                expired = self.purge_expired_locked(now_t, to_drop);
            }
            if self.len >= self.capacity {
                evicted = self.evict_one_locked(to_drop);
            }
        }
        let node = Node {
            hash: h,
            key,
            value,
            expires_at,
            ttl_duration,
            visited: AtomicBool::new(false),
            prev: None,
            next: None,
        };
        let slot = if let Some(free_idx) = self.free_list.pop() {
            self.nodes[free_idx] = Some(node);
            free_idx
        } else {
            let idx = self.nodes.len();
            self.nodes.push(Some(node));
            idx
        };
        self.push_front(slot);
        self.index.entry(h).or_default().push(slot);
        self.len += 1;
        (expired, evicted)
    }
}

#[repr(align(64))]
struct CacheShard {
    inner: RwLock<ShardInner>,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    expirations: AtomicU64,
}

enum SieveReadOutcome {
    Hit(Py<PyAny>),
    Miss,
    Expired(usize),
    SlowPath,
}

/// Safe-Rust (`#![forbid(unsafe_code)]`) sharded SIEVE/LRU cache with TTL/TTI
/// and out-of-lock per-key singleflight coalescing (`gil_used = false`).
///
/// Under `policy="sieve"` (default) without sliding TTI, cache hits execute under
/// a shared `parking_lot::RwLock::read()` and flip `Node.visited` (`AtomicBool`)
/// via test-and-test-and-set (`Relaxed`) — zero exclusive write-lock contention on
/// hot keys. Per-shard cache-line-aligned counters eliminate global telemetry
/// cache-line ping-pong, and `has_ttl` avoids `Instant::now()` syscalls when no
/// TTL entries exist.
#[pyclass(frozen)]
pub struct NativeLRUCache {
    maxsize: usize,
    default_ttl: Option<Duration>,
    tti_enabled: bool,
    policy: EvictionPolicy,
    policy_name: &'static str,
    has_ttl: AtomicBool,
    shards: Vec<CacheShard>,
    shard_mask: usize,
}

impl NativeLRUCache {
    #[inline]
    fn maybe_now(&self) -> Option<Instant> {
        if self.has_ttl.load(Ordering::Relaxed) {
            Some(Instant::now())
        } else {
            None
        }
    }

    #[inline]
    fn mark_has_ttl(&self, eff_ttl: Option<Duration>) {
        if eff_ttl.is_some() && !self.has_ttl.load(Ordering::Relaxed) {
            self.has_ttl.store(true, Ordering::Relaxed);
        }
    }

    #[inline]
    fn can_use_shared_read(&self) -> bool {
        self.policy == EvictionPolicy::Sieve && !self.tti_enabled
    }

    #[inline]
    fn mark_visited_ttas(node: &Node) {
        if !node.visited.load(Ordering::Relaxed) {
            node.visited.store(true, Ordering::Relaxed);
        }
    }

    fn resolve_slow_slot(
        &self,
        py: Python<'_>,
        shard: &CacheShard,
        h: u64,
        key: &Bound<'_, PyAny>,
    ) -> PyResult<Option<(usize, FastKey)>> {
        let candidates: Vec<(usize, FastKey)> = {
            let guard = shard.inner.read();
            match guard.index.get(&h) {
                Some(slots) => slots
                    .iter()
                    .filter_map(|&s| {
                        guard.nodes[s]
                            .as_ref()
                            .map(|n| (s, n.key.clone_with_py(py)))
                    })
                    .collect(),
                None => Vec::new(),
            }
        };
        let target_ptr = key.as_ptr();
        for (slot, ck) in candidates {
            let is_eq = match &ck {
                FastKey::Py(obj) => obj.as_ptr() == target_ptr || obj.bind(py).eq(key)?,
                _ => ck.to_py(py).bind(py).eq(key)?,
            };
            if is_eq {
                return Ok(Some((slot, ck)));
            }
        }
        Ok(None)
    }

    fn key_matches_slot(slot_key: &FastKey, expected: &FastKey) -> bool {
        match (slot_key, expected) {
            (FastKey::Str(a), FastKey::Str(b)) => a == b,
            (FastKey::Int(a), FastKey::Int(b)) => a == b,
            (FastKey::Py(a), FastKey::Py(b)) => a.as_ptr() == b.as_ptr(),
            _ => false,
        }
    }

    fn parse_ttl(ttl: Option<f64>) -> PyResult<Option<Duration>> {
        match ttl {
            None => Ok(None),
            Some(secs) if secs > 0.0 && secs.is_finite() => Ok(Some(Duration::from_secs_f64(secs))),
            Some(_) => Err(PyValueError::new_err("ttl must be positive when specified")),
        }
    }

    /// Remove a confirmed-expired slot under a write lock, dropping Python objects outside the lock.
    fn expire_slot_write(&self, shard: &CacheShard, slot: usize, now: Instant) -> bool {
        let mut to_drop: Vec<Py<PyAny>> = Vec::new();
        let removed = {
            let mut guard = shard.inner.write();
            if guard.nodes.get(slot).and_then(|o| o.as_ref()).is_some_and(|n| {
                n.expires_at.is_some_and(|exp| now >= exp)
            }) {
                guard.remove_slot(slot, &mut to_drop);
                true
            } else {
                false
            }
        };
        drop(to_drop);
        if removed {
            shard.expirations.fetch_add(1, Ordering::Relaxed);
        }
        removed
    }
}

#[pymethods]
impl NativeLRUCache {
    #[new]
    #[pyo3(signature = (maxsize = 1024, ttl = None, num_shards = 16, policy = "sieve", tti = false))]
    pub fn new(
        maxsize: usize,
        ttl: Option<f64>,
        num_shards: usize,
        policy: &str,
        tti: bool,
    ) -> PyResult<Self> {
        if maxsize == 0 {
            return Err(PyValueError::new_err("maxsize must be positive"));
        }
        if num_shards == 0 || !num_shards.is_power_of_two() {
            return Err(PyValueError::new_err(
                "num_shards must be a positive power of two",
            ));
        }
        let default_ttl = Self::parse_ttl(ttl)?;
        let (eviction_policy, policy_name) = match policy.to_ascii_lowercase().as_str() {
            "sieve" => (EvictionPolicy::Sieve, "sieve"),
            "lru" => (EvictionPolicy::Lru, "lru"),
            _ => {
                return Err(PyValueError::new_err(
                    "policy must be 'sieve' or 'lru'",
                ))
            }
        };

        let mut eff_shards = 1usize;
        let limit = num_shards.min(maxsize);
        while (eff_shards << 1) <= limit {
            eff_shards <<= 1;
        }
        let base_cap = maxsize / eff_shards;
        let rem = maxsize % eff_shards;
        let mut shards = Vec::with_capacity(eff_shards);
        for i in 0..eff_shards {
            let cap = base_cap + usize::from(i < rem);
            shards.push(CacheShard {
                inner: RwLock::new(ShardInner::new(cap, eviction_policy, tti)),
                hits: AtomicU64::new(0),
                misses: AtomicU64::new(0),
                evictions: AtomicU64::new(0),
                expirations: AtomicU64::new(0),
            });
        }

        Ok(Self {
            maxsize,
            default_ttl,
            tti_enabled: tti,
            policy: eviction_policy,
            policy_name,
            has_ttl: AtomicBool::new(default_ttl.is_some()),
            shards,
            shard_mask: eff_shards - 1,
        })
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
        let now = self.maybe_now();

        // Fast shared-read-lock SIEVE path (zero exclusive write lock, TTAS visited bit).
        if self.can_use_shared_read() {
            let outcome = {
                let guard = shard.inner.read();
                match guard.fast_find_slot(h, &fkey) {
                    Ok(Some(slot)) => {
                        let node = guard.nodes[slot].as_ref().expect("valid");
                        if let Some(now_t) = now {
                            if node.expires_at.is_some_and(|exp| now_t >= exp) {
                                SieveReadOutcome::Expired(slot)
                            } else {
                                Self::mark_visited_ttas(node);
                                SieveReadOutcome::Hit(node.value.to_py(py))
                            }
                        } else {
                            Self::mark_visited_ttas(node);
                            SieveReadOutcome::Hit(node.value.to_py(py))
                        }
                    }
                    Ok(None) => SieveReadOutcome::Miss,
                    Err(_) => SieveReadOutcome::SlowPath,
                }
            };
            match outcome {
                SieveReadOutcome::Hit(v) => {
                    shard.hits.fetch_add(1, Ordering::Relaxed);
                    return Ok(v);
                }
                SieveReadOutcome::Miss => {
                    shard.misses.fetch_add(1, Ordering::Relaxed);
                    return Ok(default.unwrap_or_else(|| py.None()));
                }
                SieveReadOutcome::Expired(slot) => {
                    if let Some(now_t) = now {
                        self.expire_slot_write(shard, slot, now_t);
                    }
                    shard.misses.fetch_add(1, Ordering::Relaxed);
                    return Ok(default.unwrap_or_else(|| py.None()));
                }
                SieveReadOutcome::SlowPath => {}
            }
        } else {
            // LRU or sliding-TTI path requires write lock for recency/expiry update.
            let mut to_drop: Vec<Py<PyAny>> = Vec::new();
            let fast_outcome = {
                let mut guard = shard.inner.write();
                match guard.fast_find_slot(h, &fkey) {
                    Ok(Some(slot)) => {
                        let is_expired = now.is_some_and(|now_t| {
                            guard.nodes[slot]
                                .as_ref()
                                .and_then(|n| n.expires_at)
                                .is_some_and(|exp| now_t >= exp)
                        });
                        if is_expired {
                            guard.remove_slot(slot, &mut to_drop);
                            Some(Err(true))
                        } else {
                            let tti = guard.tti_enabled;
                            let val_py = {
                                let n = guard.nodes[slot].as_mut().expect("valid");
                                Self::mark_visited_ttas(n);
                                if tti {
                                    if let (Some(dur), Some(now_t)) = (n.ttl_duration, now) {
                                        n.expires_at = Some(now_t + dur);
                                    }
                                }
                                n.value.to_py(py)
                            };
                            if guard.policy == EvictionPolicy::Lru {
                                guard.move_to_front(slot);
                            }
                            Some(Ok(val_py))
                        }
                    }
                    Ok(None) => Some(Err(false)),
                    Err(_) => None,
                }
            };
            drop(to_drop);

            if let Some(res) = fast_outcome {
                return match res {
                    Ok(v) => {
                        shard.hits.fetch_add(1, Ordering::Relaxed);
                        Ok(v)
                    }
                    Err(expired) => {
                        if expired {
                            shard.expirations.fetch_add(1, Ordering::Relaxed);
                        }
                        shard.misses.fetch_add(1, Ordering::Relaxed);
                        Ok(default.unwrap_or_else(|| py.None()))
                    }
                };
            }
        }

        // Slow path for non-primitive keys: evaluate Python `__eq__` outside lock.
        let matched = self.resolve_slow_slot(py, shard, h, &key)?;
        let Some((slot, expected_k)) = matched else {
            shard.misses.fetch_add(1, Ordering::Relaxed);
            return Ok(default.unwrap_or_else(|| py.None()));
        };

        if self.can_use_shared_read() {
            let outcome = {
                let guard = shard.inner.read();
                if let Some(ref node) = guard.nodes[slot] {
                    if Self::key_matches_slot(&node.key, &expected_k) {
                        if now.is_some_and(|now_t| node.expires_at.is_some_and(|exp| now_t >= exp)) {
                            SieveReadOutcome::Expired(slot)
                        } else {
                            Self::mark_visited_ttas(node);
                            SieveReadOutcome::Hit(node.value.to_py(py))
                        }
                    } else {
                        SieveReadOutcome::Miss
                    }
                } else {
                    SieveReadOutcome::Miss
                }
            };
            return match outcome {
                SieveReadOutcome::Hit(v) => {
                    shard.hits.fetch_add(1, Ordering::Relaxed);
                    Ok(v)
                }
                SieveReadOutcome::Expired(s) => {
                    if let Some(now_t) = now {
                        self.expire_slot_write(shard, s, now_t);
                    }
                    shard.misses.fetch_add(1, Ordering::Relaxed);
                    Ok(default.unwrap_or_else(|| py.None()))
                }
                _ => {
                    shard.misses.fetch_add(1, Ordering::Relaxed);
                    Ok(default.unwrap_or_else(|| py.None()))
                }
            };
        }

        let mut to_drop2: Vec<Py<PyAny>> = Vec::new();
        let slow_res = {
            let mut guard = shard.inner.write();
            if let Some(ref node) = guard.nodes[slot] {
                if Self::key_matches_slot(&node.key, &expected_k) {
                    if now.is_some_and(|now_t| node.expires_at.is_some_and(|exp| now_t >= exp)) {
                        guard.remove_slot(slot, &mut to_drop2);
                        Err(true)
                    } else {
                        let tti = guard.tti_enabled;
                        let val_py = {
                            let n = guard.nodes[slot].as_mut().expect("valid");
                            Self::mark_visited_ttas(n);
                            if tti {
                                if let (Some(dur), Some(now_t)) = (n.ttl_duration, now) {
                                    n.expires_at = Some(now_t + dur);
                                }
                            }
                            n.value.to_py(py)
                        };
                        if guard.policy == EvictionPolicy::Lru {
                            guard.move_to_front(slot);
                        }
                        Ok(val_py)
                    }
                } else {
                    Err(false)
                }
            } else {
                Err(false)
            }
        };
        drop(to_drop2);

        match slow_res {
            Ok(v) => {
                shard.hits.fetch_add(1, Ordering::Relaxed);
                Ok(v)
            }
            Err(expired) => {
                if expired {
                    shard.expirations.fetch_add(1, Ordering::Relaxed);
                }
                shard.misses.fetch_add(1, Ordering::Relaxed);
                Ok(default.unwrap_or_else(|| py.None()))
            }
        }
    }

    #[pyo3(signature = (key, value, ttl = None))]
    pub fn put(
        &self,
        py: Python<'_>,
        key: Bound<'_, PyAny>,
        value: Bound<'_, PyAny>,
        ttl: Option<f64>,
    ) -> PyResult<()> {
        let eff_ttl = match ttl {
            Some(_) => Self::parse_ttl(ttl)?,
            None => self.default_ttl,
        };
        self.mark_has_ttl(eff_ttl);
        let h = compute_py_hash(&key)?;
        let fkey = FastKey::from_bound(&key);
        let sval = StoredVal::from_bound(&value);
        let shard = &self.shards[hash_to_shard(h, self.shard_mask)];
        let now = self.maybe_now();
        let expires_at = eff_ttl.and_then(|d| now.map(|t| t + d));
        let mut to_drop: Vec<Py<PyAny>> = Vec::new();

        let fast_done = {
            let mut guard = shard.inner.write();
            match guard.fast_find_slot(h, &fkey) {
                Ok(Some(slot)) => {
                    if let Some(ref mut n) = guard.nodes[slot] {
                        if let Some(pv) = std::mem::replace(&mut n.value, sval).into_py_drop_safe() {
                            to_drop.push(pv);
                        }
                        n.expires_at = expires_at;
                        n.ttl_duration = eff_ttl;
                        n.visited.store(true, Ordering::Relaxed);
                    }
                    if guard.policy == EvictionPolicy::Lru {
                        guard.move_to_front(slot);
                    }
                    Some((0u64, false))
                }
                Ok(None) => Some(guard.insert_new(
                    h,
                    fkey,
                    sval,
                    expires_at,
                    eff_ttl,
                    now,
                    &mut to_drop,
                )),
                Err(_) => None,
            }
        };
        drop(to_drop);

        if let Some((expired, evicted)) = fast_done {
            if expired > 0 {
                shard.expirations.fetch_add(expired, Ordering::Relaxed);
            }
            if evicted {
                shard.evictions.fetch_add(1, Ordering::Relaxed);
            }
            return Ok(());
        }

        // Slow path for non-primitive keys
        let matched = self.resolve_slow_slot(py, shard, h, &key)?;
        let mut to_drop2: Vec<Py<PyAny>> = Vec::new();
        let (expired, evicted) = {
            let mut guard = shard.inner.write();
            if let Some((slot, ref expected_k)) = matched {
                if let Some(ref mut n) = guard.nodes[slot] {
                    if Self::key_matches_slot(&n.key, expected_k) {
                        if let Some(pv) =
                            std::mem::replace(&mut n.value, StoredVal::from_bound(&value))
                                .into_py_drop_safe()
                        {
                            to_drop2.push(pv);
                        }
                        n.expires_at = expires_at;
                        n.ttl_duration = eff_ttl;
                        n.visited.store(true, Ordering::Relaxed);
                        if guard.policy == EvictionPolicy::Lru {
                            guard.move_to_front(slot);
                        }
                        (0u64, false)
                    } else {
                        guard.insert_new(
                            h,
                            FastKey::from_bound(&key),
                            StoredVal::from_bound(&value),
                            expires_at,
                            eff_ttl,
                            now,
                            &mut to_drop2,
                        )
                    }
                } else {
                    guard.insert_new(
                        h,
                        FastKey::from_bound(&key),
                        StoredVal::from_bound(&value),
                        expires_at,
                        eff_ttl,
                        now,
                        &mut to_drop2,
                    )
                }
            } else {
                guard.insert_new(
                    h,
                    FastKey::from_bound(&key),
                    StoredVal::from_bound(&value),
                    expires_at,
                    eff_ttl,
                    now,
                    &mut to_drop2,
                )
            }
        };
        drop(to_drop2);
        if expired > 0 {
            shard.expirations.fetch_add(expired, Ordering::Relaxed);
        }
        if evicted {
            shard.evictions.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Lookup `key`; on miss coalesce concurrent callers (singleflight) so
    /// `factory()` executes strictly once outside ALL Rust locks.
    #[pyo3(signature = (key, factory, ttl = None))]
    pub fn get_or_compute(
        &self,
        py: Python<'_>,
        key: Bound<'_, PyAny>,
        factory: Bound<'_, PyAny>,
        ttl: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let eff_ttl = match ttl {
            Some(_) => Self::parse_ttl(ttl)?,
            None => self.default_ttl,
        };
        self.mark_has_ttl(eff_ttl);
        let h = compute_py_hash(&key)?;
        let fkey = FastKey::from_bound(&key);
        let shard = &self.shards[hash_to_shard(h, self.shard_mask)];

        loop {
            let now = self.maybe_now();

            // Shared-read-lock fast hit probe for SIEVE (no write lock on hot hits!).
            if self.can_use_shared_read() {
                let hit_val = {
                    let guard = shard.inner.read();
                    match guard.fast_find_slot(h, &fkey) {
                        Ok(Some(slot)) => {
                            let node = guard.nodes[slot].as_ref().expect("valid");
                            let is_exp = now.is_some_and(|now_t| {
                                node.expires_at.is_some_and(|exp| now_t >= exp)
                            });
                            if !is_exp {
                                Self::mark_visited_ttas(node);
                                Some(node.value.to_py(py))
                            } else {
                                None
                            }
                        }
                        _ => None,
                    }
                };
                if let Some(v) = hit_val {
                    shard.hits.fetch_add(1, Ordering::Relaxed);
                    return Ok(v);
                }
            }

            let mut to_drop: Vec<Py<PyAny>> = Vec::new();
            let mut wait_gate: Option<Arc<InflightGate>> = None;
            let mut lead_gate: Option<Arc<InflightGate>> = None;
            let mut expired_in_check = false;
            let mut hit_val: Option<Py<PyAny>> = None;
            let mut needs_slow = false;

            {
                let mut guard = shard.inner.write();
                match guard.fast_find_slot(h, &fkey) {
                    Ok(Some(slot)) => {
                        let is_exp = now.is_some_and(|now_t| {
                            guard.nodes[slot]
                                .as_ref()
                                .and_then(|n| n.expires_at)
                                .is_some_and(|exp| now_t >= exp)
                        });
                        if is_exp {
                            guard.remove_slot(slot, &mut to_drop);
                            expired_in_check = true;
                        } else {
                            let tti = guard.tti_enabled;
                            let val_py = {
                                let n = guard.nodes[slot].as_mut().expect("valid");
                                Self::mark_visited_ttas(n);
                                if tti {
                                    if let (Some(dur), Some(now_t)) = (n.ttl_duration, now) {
                                        n.expires_at = Some(now_t + dur);
                                    }
                                }
                                n.value.to_py(py)
                            };
                            if guard.policy == EvictionPolicy::Lru {
                                guard.move_to_front(slot);
                            }
                            hit_val = Some(val_py);
                        }
                    }
                    Ok(None) => {}
                    Err(_) => {
                        needs_slow = true;
                    }
                }

                if hit_val.is_none() && !needs_slow {
                    // Check inflight singleflight map for this key
                    let existing_gate = guard.inflight.get(&h).and_then(|entries| {
                        entries.iter().find_map(|(k, g)| {
                            if k.fast_eq(&fkey) == Some(true) {
                                Some(Arc::clone(g))
                            } else {
                                None
                            }
                        })
                    });
                    if let Some(g) = existing_gate {
                        wait_gate = Some(g);
                    } else {
                        let g = Arc::new(InflightGate::new());
                        guard
                            .inflight
                            .entry(h)
                            .or_default()
                            .push((fkey.clone_with_py(py), Arc::clone(&g)));
                        lead_gate = Some(g);
                    }
                }
            }
            drop(to_drop);

            if expired_in_check {
                shard.expirations.fetch_add(1, Ordering::Relaxed);
            }
            if let Some(v) = hit_val {
                shard.hits.fetch_add(1, Ordering::Relaxed);
                return Ok(v);
            }

            if needs_slow {
                if let Some((slot, expected_k)) = self.resolve_slow_slot(py, shard, h, &key)? {
                    let mut td = Vec::new();
                    let found = {
                        let mut guard = shard.inner.write();
                        if let Some(ref mut n) = guard.nodes[slot] {
                            if Self::key_matches_slot(&n.key, &expected_k) {
                                if now.is_some_and(|now_t| {
                                    n.expires_at.is_some_and(|exp| now_t >= exp)
                                }) {
                                    guard.remove_slot(slot, &mut td);
                                    None
                                } else {
                                    Self::mark_visited_ttas(n);
                                    let v = n.value.to_py(py);
                                    if guard.policy == EvictionPolicy::Lru {
                                        guard.move_to_front(slot);
                                    }
                                    Some(v)
                                }
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    };
                    drop(td);
                    if let Some(v) = found {
                        shard.hits.fetch_add(1, Ordering::Relaxed);
                        return Ok(v);
                    }
                }
                shard.misses.fetch_add(1, Ordering::Relaxed);
                let computed = factory.call0()?;
                self.put(py, key, computed.clone(), ttl)?;
                return Ok(computed.unbind());
            }

            if let Some(gate) = wait_gate {
                // Detach from Python runtime while waiting so GIL-enabled builds never deadlock.
                py.detach(|| gate.wait());
                continue;
            }

            let gate = lead_gate.expect("lead gate");
            shard.misses.fetch_add(1, Ordering::Relaxed);

            // Execute Python factory strictly outside ALL Rust locks.
            let factory_result = factory.call0();

            let mut cleanup_drop: Vec<Py<PyAny>> = Vec::new();
            let mut expired_c = 0u64;
            let mut evicted_c = false;

            let final_res: PyResult<Py<PyAny>> = match factory_result {
                Ok(val_bound) => {
                    let now_done = self.maybe_now();
                    let exp_at = eff_ttl.and_then(|d| now_done.map(|t| t + d));
                    let sval = StoredVal::from_bound(&val_bound);
                    let mut guard = shard.inner.write();
                    match guard.fast_find_slot(h, &fkey) {
                        Ok(Some(slot)) => {
                            if let Some(ref mut n) = guard.nodes[slot] {
                                if let Some(pv) =
                                    std::mem::replace(&mut n.value, sval).into_py_drop_safe()
                                {
                                    cleanup_drop.push(pv);
                                }
                                n.expires_at = exp_at;
                                n.ttl_duration = eff_ttl;
                                n.visited.store(true, Ordering::Relaxed);
                            }
                            if guard.policy == EvictionPolicy::Lru {
                                guard.move_to_front(slot);
                            }
                        }
                        _ => {
                            let (ex, ev) = guard.insert_new(
                                h,
                                fkey.clone_with_py(py),
                                sval,
                                exp_at,
                                eff_ttl,
                                now_done,
                                &mut cleanup_drop,
                            );
                            expired_c = ex;
                            evicted_c = ev;
                        }
                    }
                    if let Some(entries) = guard.inflight.get_mut(&h) {
                        if let Some(pos) =
                            entries.iter().position(|(_, g)| Arc::ptr_eq(g, &gate))
                        {
                            let (old_k, _) = entries.swap_remove(pos);
                            if let Some(pk) = old_k.into_py_drop_safe() {
                                cleanup_drop.push(pk);
                            }
                        }
                        if entries.is_empty() {
                            guard.inflight.remove(&h);
                        }
                    }
                    Ok(val_bound.unbind())
                }
                Err(err) => {
                    let mut guard = shard.inner.write();
                    if let Some(entries) = guard.inflight.get_mut(&h) {
                        if let Some(pos) =
                            entries.iter().position(|(_, g)| Arc::ptr_eq(g, &gate))
                        {
                            let (old_k, _) = entries.swap_remove(pos);
                            if let Some(pk) = old_k.into_py_drop_safe() {
                                cleanup_drop.push(pk);
                            }
                        }
                        if entries.is_empty() {
                            guard.inflight.remove(&h);
                        }
                    }
                    Err(err)
                }
            };

            // Always wake waiters & drop displaced Python objects outside the shard lock!
            gate.notify_all();
            drop(cleanup_drop);
            if expired_c > 0 {
                shard.expirations.fetch_add(expired_c, Ordering::Relaxed);
            }
            if evicted_c {
                shard.evictions.fetch_add(1, Ordering::Relaxed);
            }
            return final_res;
        }
    }

    /// Pure read-only membership check (does not alter eviction state or hit/miss stats).
    pub fn contains(&self, py: Python<'_>, key: Bound<'_, PyAny>) -> PyResult<bool> {
        let h = compute_py_hash(&key)?;
        let fkey = FastKey::from_bound(&key);
        let shard = &self.shards[hash_to_shard(h, self.shard_mask)];
        let now = self.maybe_now();

        let fast_res = {
            let guard = shard.inner.read();
            match guard.fast_find_slot(h, &fkey) {
                Ok(Some(slot)) => {
                    let alive = guard.nodes[slot].as_ref().is_some_and(|n| {
                        now.is_none_or(|now_t| n.expires_at.is_none_or(|exp| now_t < exp))
                    });
                    Some(alive)
                }
                Ok(None) => Some(false),
                Err(_) => None,
            }
        };
        if let Some(r) = fast_res {
            return Ok(r);
        }

        let matched = self.resolve_slow_slot(py, shard, h, &key)?;
        let Some((slot, expected_k)) = matched else {
            return Ok(false);
        };
        let guard = shard.inner.read();
        Ok(guard.nodes[slot].as_ref().is_some_and(|n| {
            Self::key_matches_slot(&n.key, &expected_k)
                && now.is_none_or(|now_t| n.expires_at.is_none_or(|exp| now_t < exp))
        }))
    }

    pub fn delete(&self, py: Python<'_>, key: Bound<'_, PyAny>) -> PyResult<bool> {
        let h = compute_py_hash(&key)?;
        let fkey = FastKey::from_bound(&key);
        let shard = &self.shards[hash_to_shard(h, self.shard_mask)];
        let mut to_drop: Vec<Py<PyAny>> = Vec::new();

        let fast_res = {
            let mut guard = shard.inner.write();
            match guard.fast_find_slot(h, &fkey) {
                Ok(Some(slot)) => {
                    guard.remove_slot(slot, &mut to_drop);
                    Some(true)
                }
                Ok(None) => Some(false),
                Err(_) => None,
            }
        };
        drop(to_drop);
        if let Some(r) = fast_res {
            return Ok(r);
        }

        let matched = self.resolve_slow_slot(py, shard, h, &key)?;
        let Some((slot, expected_k)) = matched else {
            return Ok(false);
        };
        let mut to_drop2: Vec<Py<PyAny>> = Vec::new();
        let removed = {
            let mut guard = shard.inner.write();
            if guard.nodes[slot]
                .as_ref()
                .is_some_and(|n| Self::key_matches_slot(&n.key, &expected_k))
            {
                guard.remove_slot(slot, &mut to_drop2);
                true
            } else {
                false
            }
        };
        drop(to_drop2);
        Ok(removed)
    }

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

    #[pyo3(signature = (items, ttl = None))]
    pub fn put_many(
        &self,
        py: Python<'_>,
        items: Bound<'_, PyAny>,
        ttl: Option<f64>,
    ) -> PyResult<usize> {
        let mut count = 0usize;
        if let Ok(d) = items.cast::<PyDict>() {
            for (k, v) in d.iter() {
                self.put(py, k, v, ttl)?;
                count += 1;
            }
        } else {
            for pair in items.try_iter()? {
                let p = pair?;
                let (k, v): (Bound<'_, PyAny>, Bound<'_, PyAny>) = p.extract()?;
                self.put(py, k, v, ttl)?;
                count += 1;
            }
        }
        Ok(count)
    }

    pub fn delete_many(&self, py: Python<'_>, keys: Bound<'_, PyAny>) -> PyResult<usize> {
        let mut removed = 0usize;
        for item in keys.try_iter()? {
            let k = item?;
            if self.delete(py, k)? {
                removed += 1;
            }
        }
        Ok(removed)
    }

    pub fn clear(&self) {
        let mut to_drop: Vec<Py<PyAny>> = Vec::new();
        for shard in &self.shards {
            let mut guard = shard.inner.write();
            for n in guard.nodes.drain(..).flatten() {
                if let Some(pk) = n.key.into_py_drop_safe() {
                    to_drop.push(pk);
                }
                if let Some(pv) = n.value.into_py_drop_safe() {
                    to_drop.push(pv);
                }
            }
            guard.free_list.clear();
            guard.index.clear();
            guard.head = None;
            guard.tail = None;
            guard.hand = None;
            guard.len = 0;
        }
        drop(to_drop);
    }

    pub fn purge_expired(&self) -> u64 {
        if !self.has_ttl.load(Ordering::Relaxed) {
            return 0;
        }
        let now = Instant::now();
        let mut total = 0u64;
        let mut to_drop: Vec<Py<PyAny>> = Vec::new();
        for shard in &self.shards {
            let mut guard = shard.inner.write();
            let count = guard.purge_expired_locked(now, &mut to_drop);
            if count > 0 {
                shard.expirations.fetch_add(count, Ordering::Relaxed);
                total += count;
            }
        }
        drop(to_drop);
        total
    }

    pub fn __len__(&self) -> usize {
        let now = self.maybe_now();
        let mut total = 0usize;
        for shard in &self.shards {
            let guard = shard.inner.read();
            if let Some(now_t) = now {
                for n in guard.nodes.iter().flatten() {
                    if n.expires_at.is_none_or(|exp| now_t < exp) {
                        total += 1;
                    }
                }
            } else {
                total += guard.len;
            }
        }
        total
    }

    pub fn stats(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        let mut hits = 0u64;
        let mut misses = 0u64;
        let mut evictions = 0u64;
        let mut expirations = 0u64;
        for shard in &self.shards {
            hits += shard.hits.load(Ordering::Relaxed);
            misses += shard.misses.load(Ordering::Relaxed);
            evictions += shard.evictions.load(Ordering::Relaxed);
            expirations += shard.expirations.load(Ordering::Relaxed);
        }
        let total = hits + misses;
        let hit_rate = if total > 0 {
            (hits as f64) / (total as f64)
        } else {
            0.0
        };
        let d = PyDict::new(py);
        d.set_item("maxsize", self.maxsize)?;
        d.set_item("size", self.__len__())?;
        d.set_item("shards", self.shards.len())?;
        d.set_item("policy", self.policy_name)?;
        d.set_item("tti", self.tti_enabled)?;
        d.set_item("hits", hits)?;
        d.set_item("misses", misses)?;
        d.set_item("hit_rate", hit_rate)?;
        d.set_item("evictions", evictions)?;
        d.set_item("expirations", expirations)?;
        d.set_item("backend", "rust")?;
        Ok(d.unbind())
    }
}
