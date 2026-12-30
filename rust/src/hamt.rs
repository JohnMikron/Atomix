use parking_lot::Mutex;
use pyo3::exceptions::{PyKeyError, PyRuntimeError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyTuple};
use std::sync::Arc;

const BITS: u32 = 5;
const MASK: u64 = (1 << BITS) - 1;
/// Max valid bit shift for a 64-bit hash at 5 bits/level: 0, 5, ..., 60 (13 levels).
/// Any further collision falls back cleanly to `HamtNode::Collision`.
const MAX_SHIFT: u32 = 65;

enum Entry {
    Leaf(u64, Py<PyAny>, Py<PyAny>),
    Branch(Arc<HamtNode>),
}

impl Entry {
    fn clone_with_py(&self, py: Python<'_>) -> Self {
        match self {
            Entry::Leaf(h, k, v) => Entry::Leaf(*h, k.clone_ref(py), v.clone_ref(py)),
            Entry::Branch(node) => Entry::Branch(Arc::clone(node)),
        }
    }
}

enum HamtNode {
    Bitmap {
        bitmap: u32,
        entries: Vec<Entry>,
    },
    Collision {
        hash: u64,
        entries: Vec<(Py<PyAny>, Py<PyAny>)>,
    },
}

#[inline]
fn bit_pos(hash: u64, shift: u32) -> u32 {
    1u32 << (((hash >> shift) & MASK) as u32)
}

#[inline]
fn bitmap_index(bitmap: u32, bit: u32) -> usize {
    (bitmap & (bit - 1)).count_ones() as usize
}

impl HamtNode {
    fn empty() -> Arc<Self> {
        Arc::new(HamtNode::Bitmap {
            bitmap: 0,
            entries: Vec::new(),
        })
    }

    fn get(
        &self,
        py: Python<'_>,
        hash: u64,
        key: &Bound<'_, PyAny>,
        shift: u32,
    ) -> PyResult<Option<Py<PyAny>>> {
        match self {
            HamtNode::Bitmap { bitmap, entries } => {
                if shift >= MAX_SHIFT {
                    return Ok(None);
                }
                let bit = bit_pos(hash, shift);
                if (bitmap & bit) == 0 {
                    return Ok(None);
                }
                let idx = bitmap_index(*bitmap, bit);
                match &entries[idx] {
                    Entry::Leaf(h, k, v) => {
                        if *h == hash && (k.as_ptr() == key.as_ptr() || k.bind(py).eq(key)?) {
                            Ok(Some(v.clone_ref(py)))
                        } else {
                            Ok(None)
                        }
                    }
                    Entry::Branch(child) => child.get(py, hash, key, shift + BITS),
                }
            }
            HamtNode::Collision { hash: ch, entries } => {
                if *ch != hash {
                    return Ok(None);
                }
                for (k, v) in entries {
                    if k.as_ptr() == key.as_ptr() || k.bind(py).eq(key)? {
                        return Ok(Some(v.clone_ref(py)));
                    }
                }
                Ok(None)
            }
        }
    }

    fn assoc(
        node: &Arc<Self>,
        py: Python<'_>,
        hash: u64,
        key: &Bound<'_, PyAny>,
        value: &Py<PyAny>,
        shift: u32,
    ) -> PyResult<(Arc<Self>, bool)> {
        match node.as_ref() {
            HamtNode::Bitmap { bitmap, entries } => {
                let bit = bit_pos(hash, shift);
                let idx = bitmap_index(*bitmap, bit);

                if (bitmap & bit) == 0 {
                    let mut new_entries = Vec::with_capacity(entries.len() + 1);
                    for e in &entries[..idx] {
                        new_entries.push(e.clone_with_py(py));
                    }
                    new_entries.push(Entry::Leaf(
                        hash,
                        key.clone().unbind(),
                        value.clone_ref(py),
                    ));
                    for e in &entries[idx..] {
                        new_entries.push(e.clone_with_py(py));
                    }
                    return Ok((
                        Arc::new(HamtNode::Bitmap {
                            bitmap: bitmap | bit,
                            entries: new_entries,
                        }),
                        true,
                    ));
                }

                match &entries[idx] {
                    Entry::Leaf(existing_hash, existing_key, existing_val) => {
                        if *existing_hash == hash
                            && (existing_key.as_ptr() == key.as_ptr()
                                || existing_key.bind(py).eq(key)?)
                        {
                            let mut new_entries: Vec<Entry> =
                                entries.iter().map(|e| e.clone_with_py(py)).collect();
                            // Preserve existing key object on equal-key update (Python dict semantics).
                            new_entries[idx] = Entry::Leaf(
                                *existing_hash,
                                existing_key.clone_ref(py),
                                value.clone_ref(py),
                            );
                            return Ok((
                                Arc::new(HamtNode::Bitmap {
                                    bitmap: *bitmap,
                                    entries: new_entries,
                                }),
                                false,
                            ));
                        }

                        // Hash collision or deeper split needed
                        let child = Self::merge_two_leaves(
                            py,
                            *existing_hash,
                            existing_key.clone_ref(py),
                            existing_val.clone_ref(py),
                            hash,
                            key.clone().unbind(),
                            value.clone_ref(py),
                            shift + BITS,
                        );
                        let mut new_entries: Vec<Entry> =
                            entries.iter().map(|e| e.clone_with_py(py)).collect();
                        new_entries[idx] = Entry::Branch(child);
                        Ok((
                            Arc::new(HamtNode::Bitmap {
                                bitmap: *bitmap,
                                entries: new_entries,
                            }),
                            true,
                        ))
                    }
                    Entry::Branch(child) => {
                        let (new_child, added) =
                            Self::assoc(child, py, hash, key, value, shift + BITS)?;
                        let mut new_entries: Vec<Entry> =
                            entries.iter().map(|e| e.clone_with_py(py)).collect();
                        new_entries[idx] = Entry::Branch(new_child);
                        Ok((
                            Arc::new(HamtNode::Bitmap {
                                bitmap: *bitmap,
                                entries: new_entries,
                            }),
                            added,
                        ))
                    }
                }
            }
            HamtNode::Collision { hash: ch, entries } => {
                if *ch == hash {
                    let mut new_entries: Vec<(Py<PyAny>, Py<PyAny>)> = entries
                        .iter()
                        .map(|(k, v)| (k.clone_ref(py), v.clone_ref(py)))
                        .collect();
                    for (k, v) in new_entries.iter_mut() {
                        if k.as_ptr() == key.as_ptr() || k.bind(py).eq(key)? {
                            *v = value.clone_ref(py);
                            return Ok((
                                Arc::new(HamtNode::Collision {
                                    hash: *ch,
                                    entries: new_entries,
                                }),
                                false,
                            ));
                        }
                    }
                    new_entries.push((key.clone().unbind(), value.clone_ref(py)));
                    Ok((
                        Arc::new(HamtNode::Collision {
                            hash: *ch,
                            entries: new_entries,
                        }),
                        true,
                    ))
                } else {
                    // Wrap existing collision node under a bitmap node at `shift`
                    let c_bit = bit_pos(*ch, shift);
                    let wrapper = Arc::new(HamtNode::Bitmap {
                        bitmap: c_bit,
                        entries: vec![Entry::Branch(Arc::clone(node))],
                    });
                    Self::assoc(&wrapper, py, hash, key, value, shift)
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments, clippy::only_used_in_recursion)]
    fn merge_two_leaves(
        py: Python<'_>,
        h1: u64,
        k1: Py<PyAny>,
        v1: Py<PyAny>,
        h2: u64,
        k2: Py<PyAny>,
        v2: Py<PyAny>,
        shift: u32,
    ) -> Arc<Self> {
        if h1 == h2 || shift >= MAX_SHIFT {
            return Arc::new(HamtNode::Collision {
                hash: h1,
                entries: vec![(k1, v1), (k2, v2)],
            });
        }
        let b1 = bit_pos(h1, shift);
        let b2 = bit_pos(h2, shift);
        if b1 == b2 {
            let child = Self::merge_two_leaves(py, h1, k1, v1, h2, k2, v2, shift + BITS);
            Arc::new(HamtNode::Bitmap {
                bitmap: b1,
                entries: vec![Entry::Branch(child)],
            })
        } else if b1 < b2 {
            Arc::new(HamtNode::Bitmap {
                bitmap: b1 | b2,
                entries: vec![Entry::Leaf(h1, k1, v1), Entry::Leaf(h2, k2, v2)],
            })
        } else {
            Arc::new(HamtNode::Bitmap {
                bitmap: b1 | b2,
                entries: vec![Entry::Leaf(h2, k2, v2), Entry::Leaf(h1, k1, v1)],
            })
        }
    }

    fn dissoc(
        node: &Arc<Self>,
        py: Python<'_>,
        hash: u64,
        key: &Bound<'_, PyAny>,
        shift: u32,
    ) -> PyResult<(Option<Arc<Self>>, bool)> {
        match node.as_ref() {
            HamtNode::Bitmap { bitmap, entries } => {
                if shift >= MAX_SHIFT {
                    return Ok((Some(Arc::clone(node)), false));
                }
                let bit = bit_pos(hash, shift);
                if (bitmap & bit) == 0 {
                    return Ok((Some(Arc::clone(node)), false));
                }
                let idx = bitmap_index(*bitmap, bit);
                match &entries[idx] {
                    Entry::Leaf(h, k, _) => {
                        if *h == hash && (k.as_ptr() == key.as_ptr() || k.bind(py).eq(key)?) {
                            let new_bitmap = bitmap & !bit;
                            if new_bitmap == 0 {
                                return Ok((None, true));
                            }
                            let mut new_entries = Vec::with_capacity(entries.len() - 1);
                            for (i, e) in entries.iter().enumerate() {
                                if i != idx {
                                    new_entries.push(e.clone_with_py(py));
                                }
                            }
                            return Ok((
                                Some(Arc::new(HamtNode::Bitmap {
                                    bitmap: new_bitmap,
                                    entries: new_entries,
                                })),
                                true,
                            ));
                        }
                        Ok((Some(Arc::clone(node)), false))
                    }
                    Entry::Branch(child) => {
                        let (new_child_opt, removed) =
                            Self::dissoc(child, py, hash, key, shift + BITS)?;
                        if !removed {
                            return Ok((Some(Arc::clone(node)), false));
                        }
                        match new_child_opt {
                            None => {
                                let new_bitmap = bitmap & !bit;
                                if new_bitmap == 0 {
                                    return Ok((None, true));
                                }
                                let mut new_entries = Vec::with_capacity(entries.len() - 1);
                                for (i, e) in entries.iter().enumerate() {
                                    if i != idx {
                                        new_entries.push(e.clone_with_py(py));
                                    }
                                }
                                Ok((
                                    Some(Arc::new(HamtNode::Bitmap {
                                        bitmap: new_bitmap,
                                        entries: new_entries,
                                    })),
                                    true,
                                ))
                            }
                            Some(new_child) => {
                                let mut new_entries: Vec<Entry> =
                                    entries.iter().map(|e| e.clone_with_py(py)).collect();
                                // Collapse single-leaf Branch back into a direct Leaf to keep trie compact.
                                let collapsed = match new_child.as_ref() {
                                    HamtNode::Bitmap {
                                        entries: child_entries,
                                        ..
                                    } if child_entries.len() == 1 => match &child_entries[0] {
                                        Entry::Leaf(lh, lk, lv) => Some(Entry::Leaf(
                                            *lh,
                                            lk.clone_ref(py),
                                            lv.clone_ref(py),
                                        )),
                                        Entry::Branch(_) => None,
                                    },
                                    _ => None,
                                };
                                new_entries[idx] = collapsed.unwrap_or(Entry::Branch(new_child));
                                Ok((
                                    Some(Arc::new(HamtNode::Bitmap {
                                        bitmap: *bitmap,
                                        entries: new_entries,
                                    })),
                                    true,
                                ))
                            }
                        }
                    }
                }
            }
            HamtNode::Collision { hash: ch, entries } => {
                if *ch != hash {
                    return Ok((Some(Arc::clone(node)), false));
                }
                let mut new_entries = Vec::with_capacity(entries.len());
                let mut removed = false;
                for (k, v) in entries {
                    if !removed && (k.as_ptr() == key.as_ptr() || k.bind(py).eq(key)?) {
                        removed = true;
                    } else {
                        new_entries.push((k.clone_ref(py), v.clone_ref(py)));
                    }
                }
                if !removed {
                    return Ok((Some(Arc::clone(node)), false));
                }
                if new_entries.is_empty() {
                    Ok((None, true))
                } else {
                    Ok((
                        Some(Arc::new(HamtNode::Collision {
                            hash: *ch,
                            entries: new_entries,
                        })),
                        true,
                    ))
                }
            }
        }
    }

    fn collect_items(&self, py: Python<'_>, out: &mut Vec<(Py<PyAny>, Py<PyAny>)>) {
        match self {
            HamtNode::Bitmap { entries, .. } => {
                for entry in entries {
                    match entry {
                        Entry::Leaf(_, k, v) => out.push((k.clone_ref(py), v.clone_ref(py))),
                        Entry::Branch(child) => child.collect_items(py, out),
                    }
                }
            }
            HamtNode::Collision { entries, .. } => {
                for (k, v) in entries {
                    out.push((k.clone_ref(py), v.clone_ref(py)));
                }
            }
        }
    }
}

/// Immutable 32-way bitmap-indexed HAMT with `Arc` structural sharing (lock-free reads).
#[pyclass(frozen)]
pub struct NativePersistentHashMap {
    root: Arc<HamtNode>,
    size: usize,
}

#[pymethods]
impl NativePersistentHashMap {
    #[new]
    pub fn new() -> Self {
        Self {
            root: HamtNode::empty(),
            size: 0,
        }
    }

    #[classmethod]
    pub fn from_dict(
        _cls: &Bound<'_, pyo3::types::PyType>,
        py: Python<'_>,
        d: Bound<'_, PyDict>,
    ) -> PyResult<Self> {
        let mut root = HamtNode::empty();
        let mut size = 0usize;
        for (k, v) in d.iter() {
            let h = k.hash()? as u64;
            let val = v.unbind();
            let (next_root, added) = HamtNode::assoc(&root, py, h, &k, &val, 0)?;
            root = next_root;
            if added {
                size += 1;
            }
        }
        Ok(Self { root, size })
    }

    pub fn __len__(&self) -> usize {
        self.size
    }

    pub fn __bool__(&self) -> bool {
        self.size > 0
    }

    #[pyo3(signature = (key, default = None))]
    pub fn get(
        &self,
        py: Python<'_>,
        key: Bound<'_, PyAny>,
        default: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let h = key.hash()? as u64;
        match self.root.get(py, h, &key, 0)? {
            Some(v) => Ok(v),
            None => Ok(default.unwrap_or_else(|| py.None())),
        }
    }

    pub fn __getitem__(&self, py: Python<'_>, key: Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let h = key.hash()? as u64;
        match self.root.get(py, h, &key, 0)? {
            Some(v) => Ok(v),
            None => Err(PyKeyError::new_err(key.unbind())),
        }
    }

    pub fn contains(&self, py: Python<'_>, key: Bound<'_, PyAny>) -> PyResult<bool> {
        let h = key.hash()? as u64;
        Ok(self.root.get(py, h, &key, 0)?.is_some())
    }

    pub fn __contains__(&self, py: Python<'_>, key: Bound<'_, PyAny>) -> PyResult<bool> {
        self.contains(py, key)
    }

    pub fn assoc(
        &self,
        py: Python<'_>,
        key: Bound<'_, PyAny>,
        value: Py<PyAny>,
    ) -> PyResult<Self> {
        let h = key.hash()? as u64;
        let (new_root, added) = HamtNode::assoc(&self.root, py, h, &key, &value, 0)?;
        Ok(Self {
            root: new_root,
            size: self.size + usize::from(added),
        })
    }

    pub fn dissoc(&self, py: Python<'_>, key: Bound<'_, PyAny>) -> PyResult<Self> {
        let h = key.hash()? as u64;
        let (new_root_opt, removed) = HamtNode::dissoc(&self.root, py, h, &key, 0)?;
        Ok(Self {
            root: new_root_opt.unwrap_or_else(HamtNode::empty),
            size: self.size - usize::from(removed),
        })
    }

    pub fn as_transient(&self) -> NativeTransientHashMap {
        NativeTransientHashMap {
            state: Mutex::new(Some((Arc::clone(&self.root), self.size))),
        }
    }

    pub fn to_dict(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        let mut pairs = Vec::with_capacity(self.size);
        self.root.collect_items(py, &mut pairs);
        let d = PyDict::new(py);
        for (k, v) in pairs {
            d.set_item(k, v)?;
        }
        Ok(d.unbind())
    }

    pub fn items(&self, py: Python<'_>) -> PyResult<Py<PyList>> {
        let mut pairs = Vec::with_capacity(self.size);
        self.root.collect_items(py, &mut pairs);
        let tuples: Vec<Py<PyTuple>> = pairs
            .into_iter()
            .map(|(k, v)| PyTuple::new(py, [k, v]).map(|t| t.unbind()))
            .collect::<PyResult<_>>()?;
        Ok(PyList::new(py, tuples)?.unbind())
    }

    pub fn keys(&self, py: Python<'_>) -> PyResult<Py<PyList>> {
        let mut pairs = Vec::with_capacity(self.size);
        self.root.collect_items(py, &mut pairs);
        let keys: Vec<Py<PyAny>> = pairs.into_iter().map(|(k, _)| k).collect();
        Ok(PyList::new(py, keys)?.unbind())
    }

    pub fn values(&self, py: Python<'_>) -> PyResult<Py<PyList>> {
        let mut pairs = Vec::with_capacity(self.size);
        self.root.collect_items(py, &mut pairs);
        let vals: Vec<Py<PyAny>> = pairs.into_iter().map(|(_, v)| v).collect();
        Ok(PyList::new(py, vals)?.unbind())
    }
}

/// Batch builder companion for `NativePersistentHashMap` with O(1) `persistent()` freeze.
#[pyclass(frozen)]
pub struct NativeTransientHashMap {
    state: Mutex<Option<(Arc<HamtNode>, usize)>>,
}

#[pymethods]
impl NativeTransientHashMap {
    #[new]
    pub fn new() -> Self {
        Self {
            state: Mutex::new(Some((HamtNode::empty(), 0))),
        }
    }

    pub fn __len__(&self) -> PyResult<usize> {
        let guard = self.state.lock();
        match guard.as_ref() {
            Some((_, sz)) => Ok(*sz),
            None => Err(PyRuntimeError::new_err(
                "Transient hash map cannot be accessed after persistent() call",
            )),
        }
    }

    pub fn assoc<'py>(
        slf: Bound<'py, Self>,
        py: Python<'py>,
        key: Bound<'py, PyAny>,
        value: Py<PyAny>,
    ) -> PyResult<Bound<'py, Self>> {
        let h = key.hash()? as u64;
        for attempt in 0..10_000usize {
            let (root, size) = {
                let guard = slf.get().state.lock();
                match guard.as_ref() {
                    Some((r, sz)) => (Arc::clone(r), *sz),
                    None => {
                        return Err(PyRuntimeError::new_err(
                            "Transient hash map cannot be modified after persistent() call",
                        ))
                    }
                }
            };
            // Compute updated tree outside the mutex so Python `__eq__` never runs under lock.
            let (next_root, added) = HamtNode::assoc(&root, py, h, &key, &value, 0)?;
            let committed = {
                let mut guard = slf.get().state.lock();
                match guard.as_ref() {
                    None => {
                        return Err(PyRuntimeError::new_err(
                            "Transient hash map cannot be modified after persistent() call",
                        ))
                    }
                    Some((cur_root, _)) if Arc::ptr_eq(cur_root, &root) => {
                        *guard = Some((next_root, size + usize::from(added)));
                        true
                    }
                    Some(_) => false,
                }
            };
            if committed {
                return Ok(slf);
            }
            if attempt >= 8 {
                std::thread::yield_now();
            }
        }
        Err(PyRuntimeError::new_err(
            "NativeTransientHashMap.assoc() exceeded max retries under concurrent modification",
        ))
    }

    pub fn dissoc<'py>(
        slf: Bound<'py, Self>,
        py: Python<'py>,
        key: Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, Self>> {
        let h = key.hash()? as u64;
        for attempt in 0..10_000usize {
            let (root, size) = {
                let guard = slf.get().state.lock();
                match guard.as_ref() {
                    Some((r, sz)) => (Arc::clone(r), *sz),
                    None => {
                        return Err(PyRuntimeError::new_err(
                            "Transient hash map cannot be modified after persistent() call",
                        ))
                    }
                }
            };
            let (next_root_opt, removed) = HamtNode::dissoc(&root, py, h, &key, 0)?;
            let committed = {
                let mut guard = slf.get().state.lock();
                match guard.as_ref() {
                    None => {
                        return Err(PyRuntimeError::new_err(
                            "Transient hash map cannot be modified after persistent() call",
                        ))
                    }
                    Some((cur_root, _)) if Arc::ptr_eq(cur_root, &root) => {
                        *guard = Some((
                            next_root_opt.unwrap_or_else(HamtNode::empty),
                            size - usize::from(removed),
                        ));
                        true
                    }
                    Some(_) => false,
                }
            };
            if committed {
                return Ok(slf);
            }
            if attempt >= 8 {
                std::thread::yield_now();
            }
        }
        Err(PyRuntimeError::new_err(
            "NativeTransientHashMap.dissoc() exceeded max retries under concurrent modification",
        ))
    }

    pub fn persistent(&self) -> PyResult<NativePersistentHashMap> {
        let mut guard = self.state.lock();
        match guard.take() {
            Some((root, size)) => Ok(NativePersistentHashMap { root, size }),
            None => Err(PyRuntimeError::new_err(
                "Transient hash map already frozen via persistent()",
            )),
        }
    }
}
