use crate::concurrent_dict::{compute_py_hash, hash_to_shard, FastKey, StoredVal};
use parking_lot::{Condvar, Mutex, RwLock};
use pyo3::exceptions::{PyKeyError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyTuple};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::ThreadId;
use std::time::{Duration, Instant};

const DEFAULT_MAX_RETRIES: usize = 100_000;

#[inline]
fn backoff_spin(attempt: usize) {
    if attempt < 8 {
        std::hint::spin_loop();
    } else {
        std::thread::yield_now();
    }
}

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
    leader_tid: ThreadId,
    done: Mutex<bool>,
    cond: Condvar,
}

impl InflightGate {
    fn new(leader_tid: ThreadId) -> Self {
        Self {
            leader_tid,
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
    fn fast_find_slot(&self, h: u64, fkey: &FastKey) -> Result<Option<usize>, ()> {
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
            Err(())
        } else {
            Ok(None)
        }
    }

    #[inline]
    fn fast_find_inflight(&self, h: u64, fkey: &FastKey) -> Result<Option<Arc<InflightGate>>, ()> {
        let Some(entries) = self.inflight.get(&h) else {
            return Ok(None);
        };
        let mut saw_ambiguous = false;
        for (k, g) in entries {
            match k.fast_eq(fkey) {
                Some(true) => return Ok(Some(Arc::clone(g))),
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

    fn remove_inflight_gate(
        &mut self,
        h: u64,
        gate: &Arc<InflightGate>,
        to_drop: &mut Vec<Py<PyAny>>,
    ) -> bool {
        if let Some(entries) = self.inflight.get_mut(&h) {
            if let Some(pos) = entries.iter().position(|(_, g)| Arc::ptr_eq(g, gate)) {
                let (old_k, _) = entries.swap_remove(pos);
                if let Some(pk) = old_k.into_py_drop_safe() {
                    to_drop.push(pk);
                }
                if entries.is_empty() {
                    self.inflight.remove(&h);
                }
                return true;
            }
        }
        false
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
        has_any_ttl: bool,
        now_opt: &mut Option<Instant>,
        to_drop: &mut Vec<Py<PyAny>>,
    ) -> (u64, bool) {
        let mut expired = 0u64;
        let mut evicted = false;
        if self.len >= self.capacity {
            if has_any_ttl {
                let now_t = *now_opt.get_or_insert_with(Instant::now);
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

#[cfg_attr(any(target_arch = "aarch64", target_arch = "arm64ec"), repr(align(128)))]
#[cfg_attr(not(any(target_arch = "aarch64", target_arch = "arm64ec")), repr(align(64)))]
struct CacheShard {
    version: AtomicU64,
    clear_epoch: AtomicU64,
    inner: RwLock<ShardInner>,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    expirations: AtomicU64,
}

enum SieveReadOutcome {
    Hit(Py<PyAny>),
    Miss,
    Expired(usize, Instant),
    SlowPath,
}

/// Safe-Rust (`#![forbid(unsafe_code)]`) sharded SIEVE/LRU cache with TTL/TTI
/// and out-of-lock per-key singleflight coalescing (`gil_used = false`).
///
/// Under `policy="sieve"` (default) without sliding TTI, cache hits execute under
/// a shared `parking_lot::RwLock::read()` and flip `Node.visited` (`AtomicBool`)
/// via test-and-test-and-set (`Relaxed`) — zero exclusive write-lock contention on
/// hot keys. Per-shard cache-line-aligned counters eliminate global telemetry
/// cache-line ping-pong, and per-node lazy `Instant::now()` avoids OS clock
/// syscalls whenever an entry has no TTL.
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

type SlowSlotCandidates = Vec<(usize, FastKey)>;
type SlowInflightCandidates = Vec<(FastKey, Arc<InflightGate>)>;

impl NativeLRUCache {
    #[inline]
    fn mark_has_ttl(&self, eff_ttl: Option<Duration>) {
        if eff_ttl.is_some() && !self.has_ttl.load(Ordering::Acquire) {
            self.has_ttl.store(true, Ordering::Release);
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

    fn snapshot_slow_candidates(
        py: Python<'_>,
        shard: &CacheShard,
        h: u64,
    ) -> (u64, Vec<(usize, FastKey)>) {
        let guard = shard.inner.read();
        let ver = shard.version.load(Ordering::Acquire);
        let candidates = match guard.index.get(&h) {
            Some(slots) => slots
                .iter()
                .filter_map(|&s| {
                    guard.nodes[s]
                        .as_ref()
                        .map(|n| (s, n.key.clone_with_py(py)))
                })
                .collect(),
            None => Vec::new(),
        };
        (ver, candidates)
    }

    fn snapshot_slow_with_inflight(
        py: Python<'_>,
        shard: &CacheShard,
        h: u64,
    ) -> (u64, SlowSlotCandidates, SlowInflightCandidates) {
        let guard = shard.inner.read();
        let ver = shard.version.load(Ordering::Acquire);
        let slots = match guard.index.get(&h) {
            Some(vec) => vec
                .iter()
                .filter_map(|&s| {
                    guard.nodes[s]
                        .as_ref()
                        .map(|n| (s, n.key.clone_with_py(py)))
                })
                .collect(),
            None => Vec::new(),
        };
        let inflight = match guard.inflight.get(&h) {
            Some(vec) => vec
                .iter()
                .map(|(k, g)| (k.clone_with_py(py), Arc::clone(g)))
                .collect(),
            None => Vec::new(),
        };
        (ver, slots, inflight)
    }

    fn match_py_key_in_slots(
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        candidates: &[(usize, FastKey)],
    ) -> PyResult<Option<(usize, FastKey)>> {
        let target_ptr = key.as_ptr();
        for (slot, ck) in candidates {
            let is_eq = match ck {
                FastKey::Py(obj) => obj.as_ptr() == target_ptr || obj.bind(py).eq(key)?,
                _ => ck.to_py(py).bind(py).eq(key)?,
            };
            if is_eq {
                return Ok(Some((*slot, ck.clone_with_py(py))));
            }
        }
        Ok(None)
    }

    fn match_py_key_in_inflight(
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        candidates: &[(FastKey, Arc<InflightGate>)],
    ) -> PyResult<Option<Arc<InflightGate>>> {
        let target_ptr = key.as_ptr();
        for (ck, g) in candidates {
            let is_eq = match ck {
                FastKey::Py(obj) => obj.as_ptr() == target_ptr || obj.bind(py).eq(key)?,
                _ => ck.to_py(py).bind(py).eq(key)?,
            };
            if is_eq {
                return Ok(Some(Arc::clone(g)));
            }
        }
        Ok(None)
    }

    fn key_matches_slot(slot_key: &FastKey, expected: &FastKey) -> bool {
        match (slot_key, expected) {
            (FastKey::Str(a), FastKey::Str(b)) => a == b,
            (FastKey::Int(a), FastKey::Int(b)) => a == b,
            (FastKey::Tuple(a), FastKey::Tuple(b)) => {
                a.len() == b.len()
                    && a.iter()
                        .zip(b.iter())
                        .all(|(x, y)| Self::key_matches_slot(x, y))
            }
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
            if guard
                .nodes
                .get(slot)
                .and_then(|o| o.as_ref())
                .is_some_and(|n| n.expires_at.is_some_and(|exp| now >= exp))
            {
                guard.remove_slot(slot, &mut to_drop);
                shard.version.fetch_add(1, Ordering::Release);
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

    /// Optimistic `snap_ver` slow-path upsert guaranteeing strict key uniqueness.
    #[allow(clippy::too_many_arguments)]
    fn put_slow_optimistic(
        &self,
        py: Python<'_>,
        shard: &CacheShard,
        h: u64,
        key: &Bound<'_, PyAny>,
        fkey: &FastKey,
        sval: &StoredVal,
        expires_at: Option<Instant>,
        eff_ttl: Option<Duration>,
        now_opt: &mut Option<Instant>,
    ) -> PyResult<()> {
        let has_any_ttl = self.has_ttl.load(Ordering::Acquire);
        for attempt in 0..DEFAULT_MAX_RETRIES {
            let (snap_ver, candidates) = Self::snapshot_slow_candidates(py, shard, h);
            let matched = Self::match_py_key_in_slots(py, key, &candidates)?;

            let mut to_drop: Vec<Py<PyAny>> = Vec::new();
            let outcome = {
                let mut guard = shard.inner.write();
                if shard.version.load(Ordering::Acquire) != snap_ver {
                    None
                } else {
                    let res = if let Some((slot, ref expected_k)) = matched {
                        if let Some(ref mut n) = guard.nodes[slot] {
                            if Self::key_matches_slot(&n.key, expected_k) {
                                if let Some(pv) =
                                    std::mem::replace(&mut n.value, sval.clone_with_py(py))
                                        .into_py_drop_safe()
                                {
                                    to_drop.push(pv);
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
                                    fkey.clone_with_py(py),
                                    sval.clone_with_py(py),
                                    expires_at,
                                    eff_ttl,
                                    has_any_ttl,
                                    now_opt,
                                    &mut to_drop,
                                )
                            }
                        } else {
                            guard.insert_new(
                                h,
                                fkey.clone_with_py(py),
                                sval.clone_with_py(py),
                                expires_at,
                                eff_ttl,
                                has_any_ttl,
                                now_opt,
                                &mut to_drop,
                            )
                        }
                    } else {
                        guard.insert_new(
                            h,
                            fkey.clone_with_py(py),
                            sval.clone_with_py(py),
                            expires_at,
                            eff_ttl,
                            has_any_ttl,
                            now_opt,
                            &mut to_drop,
                        )
                    };
                    shard.version.fetch_add(1, Ordering::Release);
                    Some(res)
                }
            };
            drop(to_drop);
            if let Some((expired, evicted)) = outcome {
                if expired > 0 {
                    shard.expirations.fetch_add(expired, Ordering::Relaxed);
                }
                if evicted {
                    shard.evictions.fetch_add(1, Ordering::Relaxed);
                }
                return Ok(());
            }
            backoff_spin(attempt);
        }
        Err(PyRuntimeError::new_err(
            "NativeLRUCache.put() exceeded max retries under extreme contention",
        ))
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
            _ => return Err(PyValueError::new_err("policy must be 'sieve' or 'lru'")),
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
                version: AtomicU64::new(0),
                clear_epoch: AtomicU64::new(0),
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
        let mut now_opt: Option<Instant> = None;

        // Fast shared-read-lock SIEVE path (zero exclusive write lock, lazy per-node Instant::now).
        if self.can_use_shared_read() {
            let outcome = {
                let guard = shard.inner.read();
                match guard.fast_find_slot(h, &fkey) {
                    Ok(Some(slot)) => {
                        let node = guard.nodes[slot].as_ref().expect("valid");
                        if let Some(exp) = node.expires_at {
                            let now_t = *now_opt.get_or_insert_with(Instant::now);
                            if now_t >= exp {
                                SieveReadOutcome::Expired(slot, now_t)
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
                    Err(()) => SieveReadOutcome::SlowPath,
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
                SieveReadOutcome::Expired(slot, now_t) => {
                    self.expire_slot_write(shard, slot, now_t);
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
                        let exp_opt = guard.nodes[slot].as_ref().and_then(|n| n.expires_at);
                        let is_expired = if let Some(exp) = exp_opt {
                            let now_t = *now_opt.get_or_insert_with(Instant::now);
                            now_t >= exp
                        } else {
                            false
                        };
                        if is_expired {
                            guard.remove_slot(slot, &mut to_drop);
                            shard.version.fetch_add(1, Ordering::Release);
                            Some(Err(true))
                        } else {
                            let tti = guard.tti_enabled;
                            let val_py = {
                                let n = guard.nodes[slot].as_mut().expect("valid");
                                Self::mark_visited_ttas(n);
                                if tti {
                                    if let Some(dur) = n.ttl_duration {
                                        let now_t = *now_opt.get_or_insert_with(Instant::now);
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
                    Err(()) => None,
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
        let (_, candidates) = Self::snapshot_slow_candidates(py, shard, h);
        let matched = Self::match_py_key_in_slots(py, &key, &candidates)?;
        let Some((slot, expected_k)) = matched else {
            shard.misses.fetch_add(1, Ordering::Relaxed);
            return Ok(default.unwrap_or_else(|| py.None()));
        };

        if self.can_use_shared_read() {
            let outcome = {
                let guard = shard.inner.read();
                if let Some(node) = guard.nodes.get(slot).and_then(|o| o.as_ref()) {
                    if Self::key_matches_slot(&node.key, &expected_k) {
                        if let Some(exp) = node.expires_at {
                            let now_t = *now_opt.get_or_insert_with(Instant::now);
                            if now_t >= exp {
                                SieveReadOutcome::Expired(slot, now_t)
                            } else {
                                Self::mark_visited_ttas(node);
                                SieveReadOutcome::Hit(node.value.to_py(py))
                            }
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
                SieveReadOutcome::Expired(s, now_t) => {
                    self.expire_slot_write(shard, s, now_t);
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
            if let Some(node) = guard.nodes.get(slot).and_then(|o| o.as_ref()) {
                if Self::key_matches_slot(&node.key, &expected_k) {
                    let is_expired = if let Some(exp) = node.expires_at {
                        let now_t = *now_opt.get_or_insert_with(Instant::now);
                        now_t >= exp
                    } else {
                        false
                    };
                    if is_expired {
                        guard.remove_slot(slot, &mut to_drop2);
                        shard.version.fetch_add(1, Ordering::Release);
                        Err(true)
                    } else {
                        let tti = guard.tti_enabled;
                        let val_py = {
                            let n = guard.nodes[slot].as_mut().expect("valid");
                            Self::mark_visited_ttas(n);
                            if tti {
                                if let Some(dur) = n.ttl_duration {
                                    let now_t = *now_opt.get_or_insert_with(Instant::now);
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
        let mut now_opt: Option<Instant> = eff_ttl.map(|_| Instant::now());
        let expires_at = eff_ttl.and_then(|d| now_opt.map(|t| t + d));
        let has_any_ttl = self.has_ttl.load(Ordering::Acquire);
        let mut to_drop: Vec<Py<PyAny>> = Vec::new();

        let fast_done = {
            let mut guard = shard.inner.write();
            match guard.fast_find_slot(h, &fkey) {
                Ok(Some(slot)) => {
                    if let Some(ref mut n) = guard.nodes[slot] {
                        if let Some(pv) =
                            std::mem::replace(&mut n.value, sval.clone_with_py(py))
                                .into_py_drop_safe()
                        {
                            to_drop.push(pv);
                        }
                        n.expires_at = expires_at;
                        n.ttl_duration = eff_ttl;
                        n.visited.store(true, Ordering::Relaxed);
                    }
                    if guard.policy == EvictionPolicy::Lru {
                        guard.move_to_front(slot);
                    }
                    shard.version.fetch_add(1, Ordering::Release);
                    Some((0u64, false))
                }
                Ok(None) => {
                    let res = guard.insert_new(
                        h,
                        fkey.clone_with_py(py),
                        sval.clone_with_py(py),
                        expires_at,
                        eff_ttl,
                        has_any_ttl,
                        &mut now_opt,
                        &mut to_drop,
                    );
                    shard.version.fetch_add(1, Ordering::Release);
                    Some(res)
                }
                Err(()) => None,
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

        // Slow path for non-primitive keys: optimistic snap_ver loop guaranteeing uniqueness.
        self.put_slow_optimistic(
            py,
            shard,
            h,
            &key,
            &fkey,
            &sval,
            expires_at,
            eff_ttl,
            &mut now_opt,
        )
    }

    /// Lookup `key`; on miss coalesce concurrent callers (singleflight) so
    /// `factory()` executes strictly once outside ALL Rust locks — for both
    /// primitive/tuple fast keys AND arbitrary `FastKey::Py` keys.
    ///
    /// Detects recursive same-thread same-key cycles and raises `RuntimeError`
    /// immediately rather than deadlocking, and honors concurrent `clear()`
    /// via per-shard `clear_epoch`.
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
        let cur_tid = std::thread::current().id();

        loop {
            let mut now_opt: Option<Instant> = None;

            // 1. Shared-read-lock fast hit probe for SIEVE (no write lock on hot hits!).
            if self.can_use_shared_read() {
                let hit_val = {
                    let guard = shard.inner.read();
                    match guard.fast_find_slot(h, &fkey) {
                        Ok(Some(slot)) => {
                            let node = guard.nodes[slot].as_ref().expect("valid");
                            let is_exp = if let Some(exp) = node.expires_at {
                                let now_t = *now_opt.get_or_insert_with(Instant::now);
                                now_t >= exp
                            } else {
                                false
                            };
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

            // 2. Fast-key write-lock probe + singleflight gate registration.
            let mut to_drop: Vec<Py<PyAny>> = Vec::new();
            let mut wait_gate: Option<Arc<InflightGate>> = None;
            let mut lead_gate: Option<(Arc<InflightGate>, u64)> = None;
            let mut expired_in_check = false;
            let mut hit_val: Option<Py<PyAny>> = None;
            let mut needs_slow = false;

            {
                let mut guard = shard.inner.write();
                match guard.fast_find_slot(h, &fkey) {
                    Ok(Some(slot)) => {
                        let exp_opt = guard.nodes[slot].as_ref().and_then(|n| n.expires_at);
                        let is_exp = if let Some(exp) = exp_opt {
                            let now_t = *now_opt.get_or_insert_with(Instant::now);
                            now_t >= exp
                        } else {
                            false
                        };
                        if is_exp {
                            guard.remove_slot(slot, &mut to_drop);
                            shard.version.fetch_add(1, Ordering::Release);
                            expired_in_check = true;
                        } else {
                            let tti = guard.tti_enabled;
                            let val_py = {
                                let n = guard.nodes[slot].as_mut().expect("valid");
                                Self::mark_visited_ttas(n);
                                if tti {
                                    if let Some(dur) = n.ttl_duration {
                                        let now_t = *now_opt.get_or_insert_with(Instant::now);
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
                    Err(()) => {
                        needs_slow = true;
                    }
                }

                if hit_val.is_none() && !needs_slow {
                    match guard.fast_find_inflight(h, &fkey) {
                        Ok(Some(g)) => {
                            wait_gate = Some(g);
                        }
                        Ok(None) => {
                            let epoch = shard.clear_epoch.load(Ordering::Acquire);
                            let g = Arc::new(InflightGate::new(cur_tid));
                            guard
                                .inflight
                                .entry(h)
                                .or_default()
                                .push((fkey.clone_with_py(py), Arc::clone(&g)));
                            shard.version.fetch_add(1, Ordering::Release);
                            lead_gate = Some((g, epoch));
                        }
                        Err(()) => {
                            needs_slow = true;
                        }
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

            // 3. Unified slow-path singleflight for `FastKey::Py` (out-of-lock `__eq__` + `snap_ver`).
            if needs_slow {
                let mut slow_resolved = false;
                for attempt in 0..DEFAULT_MAX_RETRIES {
                    let (snap_ver, slot_cands, inflight_cands) =
                        Self::snapshot_slow_with_inflight(py, shard, h);
                    let matched_slot = Self::match_py_key_in_slots(py, &key, &slot_cands)?;
                    let matched_inflight = if matched_slot.is_none() {
                        Self::match_py_key_in_inflight(py, &key, &inflight_cands)?
                    } else {
                        None
                    };

                    let mut td: Vec<Py<PyAny>> = Vec::new();
                    let mut slow_hit: Option<Py<PyAny>> = None;
                    let mut slow_exp = false;
                    let mut slow_wait: Option<Arc<InflightGate>> = None;
                    let mut slow_lead: Option<(Arc<InflightGate>, u64)> = None;

                    let committed = {
                        let mut guard = shard.inner.write();
                        if shard.version.load(Ordering::Acquire) != snap_ver {
                            false
                        } else {
                            let mut handled_slot = false;
                            if let Some((slot, ref expected_k)) = matched_slot {
                                if let Some(node) =
                                    guard.nodes.get(slot).and_then(|o| o.as_ref())
                                {
                                    if Self::key_matches_slot(&node.key, expected_k) {
                                        let is_exp = if let Some(exp) = node.expires_at {
                                            let now_t = *now_opt.get_or_insert_with(Instant::now);
                                            now_t >= exp
                                        } else {
                                            false
                                        };
                                        if is_exp {
                                            guard.remove_slot(slot, &mut td);
                                            shard.version.fetch_add(1, Ordering::Release);
                                            slow_exp = true;
                                            // Fall through below to register/join inflight gate.
                                        } else {
                                            let tti = guard.tti_enabled;
                                            let val_py = {
                                                let n = guard.nodes[slot].as_mut().expect("valid");
                                                Self::mark_visited_ttas(n);
                                                if tti {
                                                    if let Some(dur) = n.ttl_duration {
                                                        let now_t = *now_opt
                                                            .get_or_insert_with(Instant::now);
                                                        n.expires_at = Some(now_t + dur);
                                                    }
                                                }
                                                n.value.to_py(py)
                                            };
                                            if guard.policy == EvictionPolicy::Lru {
                                                guard.move_to_front(slot);
                                            }
                                            slow_hit = Some(val_py);
                                            handled_slot = true;
                                        }
                                    }
                                }
                            }

                            if !handled_slot {
                                if let Some(g) = matched_inflight {
                                    slow_wait = Some(g);
                                } else {
                                    let epoch = shard.clear_epoch.load(Ordering::Acquire);
                                    let g = Arc::new(InflightGate::new(cur_tid));
                                    guard
                                        .inflight
                                        .entry(h)
                                        .or_default()
                                        .push((fkey.clone_with_py(py), Arc::clone(&g)));
                                    shard.version.fetch_add(1, Ordering::Release);
                                    slow_lead = Some((g, epoch));
                                }
                            }
                            true
                        }
                    };
                    drop(td);

                    if !committed {
                        backoff_spin(attempt);
                        continue;
                    }
                    if slow_exp {
                        shard.expirations.fetch_add(1, Ordering::Relaxed);
                    }
                    if let Some(v) = slow_hit {
                        shard.hits.fetch_add(1, Ordering::Relaxed);
                        return Ok(v);
                    }
                    wait_gate = slow_wait;
                    lead_gate = slow_lead;
                    slow_resolved = true;
                    break;
                }
                if !slow_resolved {
                    return Err(PyRuntimeError::new_err(
                        "NativeLRUCache.get_or_compute() exceeded max retries under extreme contention",
                    ));
                }
            }

            if let Some(gate) = wait_gate {
                if gate.leader_tid == cur_tid {
                    return Err(PyRuntimeError::new_err(
                        "Recursive re-entrant get_or_compute() cycle detected for the same key",
                    ));
                }
                // Detach from Python runtime while waiting so GIL-enabled builds never deadlock.
                py.detach(|| gate.wait());
                continue;
            }

            let (gate, start_clear_epoch) = lead_gate.expect("lead gate");
            shard.misses.fetch_add(1, Ordering::Relaxed);

            // Execute Python factory strictly outside ALL Rust locks.
            let factory_result = factory.call0();

            let mut cleanup_drop: Vec<Py<PyAny>> = Vec::new();
            let mut expired_c = 0u64;
            let mut evicted_c = false;
            let mut needs_slow_upsert: Option<(StoredVal, Option<Instant>, Option<Instant>)> = None;

            let final_res: PyResult<Py<PyAny>> = match factory_result {
                Ok(val_bound) => {
                    let mut now_done: Option<Instant> = eff_ttl.map(|_| Instant::now());
                    let exp_at = eff_ttl.and_then(|d| now_done.map(|t| t + d));
                    let sval = StoredVal::from_bound(&val_bound);
                    let has_any_ttl = self.has_ttl.load(Ordering::Acquire);

                    {
                        let mut guard = shard.inner.write();
                        let cleared =
                            shard.clear_epoch.load(Ordering::Acquire) != start_clear_epoch;
                        guard.remove_inflight_gate(h, &gate, &mut cleanup_drop);
                        if !cleared {
                            match guard.fast_find_slot(h, &fkey) {
                                Ok(Some(slot)) => {
                                    if let Some(ref mut n) = guard.nodes[slot] {
                                        if let Some(pv) =
                                            std::mem::replace(&mut n.value, sval)
                                                .into_py_drop_safe()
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
                                Ok(None) => {
                                    let (ex, ev) = guard.insert_new(
                                        h,
                                        fkey.clone_with_py(py),
                                        sval,
                                        exp_at,
                                        eff_ttl,
                                        has_any_ttl,
                                        &mut now_done,
                                        &mut cleanup_drop,
                                    );
                                    expired_c = ex;
                                    evicted_c = ev;
                                }
                                Err(()) => {
                                    // Perform optimistic slow-path upsert outside lock below
                                    // so we never create duplicate keys.
                                    needs_slow_upsert = Some((sval, exp_at, now_done));
                                }
                            }
                        }
                        shard.version.fetch_add(1, Ordering::Release);
                    }
                    Ok(val_bound.unbind())
                }
                Err(err) => {
                    let mut guard = shard.inner.write();
                    guard.remove_inflight_gate(h, &gate, &mut cleanup_drop);
                    shard.version.fetch_add(1, Ordering::Release);
                    Err(err)
                }
            };

            // Perform slow-path upsert (if needed) BEFORE waking waiters so followers see the entry.
            if let Some((sval, exp_at, mut now_done)) = needs_slow_upsert {
                if shard.clear_epoch.load(Ordering::Acquire) == start_clear_epoch {
                    let _ = self.put_slow_optimistic(
                        py,
                        shard,
                        h,
                        &key,
                        &fkey,
                        &sval,
                        exp_at,
                        eff_ttl,
                        &mut now_done,
                    );
                }
            }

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
        let mut now_opt: Option<Instant> = None;

        let fast_res = {
            let guard = shard.inner.read();
            match guard.fast_find_slot(h, &fkey) {
                Ok(Some(slot)) => {
                    let alive = guard.nodes[slot].as_ref().is_some_and(|n| {
                        if let Some(exp) = n.expires_at {
                            let now_t = *now_opt.get_or_insert_with(Instant::now);
                            now_t < exp
                        } else {
                            true
                        }
                    });
                    Some(alive)
                }
                Ok(None) => Some(false),
                Err(()) => None,
            }
        };
        if let Some(r) = fast_res {
            return Ok(r);
        }

        let (_, candidates) = Self::snapshot_slow_candidates(py, shard, h);
        let matched = Self::match_py_key_in_slots(py, &key, &candidates)?;
        let Some((slot, expected_k)) = matched else {
            return Ok(false);
        };
        let guard = shard.inner.read();
        Ok(guard
            .nodes
            .get(slot)
            .and_then(|o| o.as_ref())
            .is_some_and(|n| {
                Self::key_matches_slot(&n.key, &expected_k)
                    && match n.expires_at {
                        Some(exp) => {
                            let now_t = *now_opt.get_or_insert_with(Instant::now);
                            now_t < exp
                        }
                        None => true,
                    }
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
                    shard.version.fetch_add(1, Ordering::Release);
                    Some(true)
                }
                Ok(None) => Some(false),
                Err(()) => None,
            }
        };
        drop(to_drop);
        if let Some(r) = fast_res {
            return Ok(r);
        }

        for attempt in 0..DEFAULT_MAX_RETRIES {
            let (snap_ver, candidates) = Self::snapshot_slow_candidates(py, shard, h);
            let matched = Self::match_py_key_in_slots(py, &key, &candidates)?;
            let Some((slot, expected_k)) = matched else {
                return Ok(false);
            };
            let mut to_drop2: Vec<Py<PyAny>> = Vec::new();
            let outcome = {
                let mut guard = shard.inner.write();
                if shard.version.load(Ordering::Acquire) != snap_ver {
                    None
                } else if guard
                    .nodes
                    .get(slot)
                    .and_then(|o| o.as_ref())
                    .is_some_and(|n| Self::key_matches_slot(&n.key, &expected_k))
                {
                    guard.remove_slot(slot, &mut to_drop2);
                    shard.version.fetch_add(1, Ordering::Release);
                    Some(true)
                } else {
                    Some(false)
                }
            };
            drop(to_drop2);
            if let Some(removed) = outcome {
                return Ok(removed);
            }
            backoff_spin(attempt);
        }
        Err(PyRuntimeError::new_err(
            "NativeLRUCache.delete() exceeded max retries under extreme contention",
        ))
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
        self.put(py, key, value, None)
    }

    pub fn __delitem__(&self, py: Python<'_>, key: Bound<'_, PyAny>) -> PyResult<()> {
        if !self.delete(py, key.clone())? {
            return Err(PyKeyError::new_err(key.unbind()));
        }
        Ok(())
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
            shard.clear_epoch.fetch_add(1, Ordering::AcqRel);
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
            if guard.nodes.capacity() > 64 {
                guard.nodes.shrink_to(64);
            }
            if guard.free_list.capacity() > 64 {
                guard.free_list.shrink_to(64);
            }
            if guard.index.capacity() > 64 {
                guard.index.shrink_to(64);
            }
            if guard.inflight.capacity() > 64 {
                guard.inflight.shrink_to(64);
            }
            shard.version.fetch_add(1, Ordering::Release);
        }
        drop(to_drop);
    }

    pub fn purge_expired(&self) -> u64 {
        if !self.has_ttl.load(Ordering::Acquire) {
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
                shard.version.fetch_add(1, Ordering::Release);
                total += count;
            }
        }
        drop(to_drop);
        total
    }

    pub fn __len__(&self) -> usize {
        let check_ttl = self.has_ttl.load(Ordering::Acquire);
        let mut now_opt: Option<Instant> = None;
        let mut total = 0usize;
        for shard in &self.shards {
            let guard = shard.inner.read();
            if check_ttl {
                for n in guard.nodes.iter().flatten() {
                    if let Some(exp) = n.expires_at {
                        let now_t = *now_opt.get_or_insert_with(Instant::now);
                        if now_t < exp {
                            total += 1;
                        }
                    } else {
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
