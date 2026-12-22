// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Bounded `O(1)` arena-backed LRU map with eviction pinning.

use std::collections::HashMap;
use std::sync::Arc;

/// Default maximum number of cached buckets per client.
///
/// Typically uses a few megabytes at full capacity while leaving at least
/// 9,984 evictable slots when up to 16 entries are pinned.
pub(super) const DEFAULT_CAPACITY: usize = 10_000;

/// Arena node backing [`BoundedLruMap`].
struct Node<V> {
    key: Arc<str>,
    value: V,
    prev: Option<usize>,
    next: Option<usize>,
    pinned: bool,
}

/// `O(1)` bounded LRU map backed by a `HashMap`, arena `Vec`, and freelist.
///
/// Pinned entries stay out of the evictable doubly-linked list so LRU eviction
/// always pops `tail` in `O(1)` without ever evicting pinned entries.
pub(super) struct BoundedLruMap<V> {
    capacity: usize,
    index: HashMap<Arc<str>, usize>,
    nodes: Vec<Option<Node<V>>>,
    freelist: Vec<usize>,
    /// Most-recently-used evictable (unpinned) node.
    head: Option<usize>,
    /// Least-recently-used evictable (unpinned) node.
    tail: Option<usize>,
}

impl<V> BoundedLruMap<V> {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            index: HashMap::new(),
            nodes: Vec::new(),
            freelist: Vec::new(),
            head: None,
            tail: None,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.index.len()
    }

    pub(super) fn get(&self, key: &str) -> Option<&V> {
        let &idx = self.index.get(key)?;
        self.nodes
            .get(idx)
            .and_then(Option::as_ref)
            .map(|n| &n.value)
    }

    pub(super) fn get_mut(&mut self, key: &str) -> Option<&mut V> {
        let &idx = self.index.get(key)?;
        self.nodes
            .get_mut(idx)
            .and_then(Option::as_mut)
            .map(|n| &mut n.value)
    }

    pub(super) fn get_mut_and_touch(&mut self, key: &str) -> Option<&mut V> {
        let &idx = self.index.get(key)?;
        self.touch(idx);
        self.nodes
            .get_mut(idx)
            .and_then(Option::as_mut)
            .map(|n| &mut n.value)
    }

    pub(super) fn can_insert_new(&self) -> bool {
        self.capacity > 0 && (self.index.len() < self.capacity || self.tail.is_some())
    }

    pub(super) fn insert(&mut self, key: &str, value: V, pinned: bool) -> Result<Option<V>, V> {
        if let Some(&idx) = self.index.get(key) {
            let was_pinned = self
                .nodes
                .get(idx)
                .and_then(Option::as_ref)
                .is_some_and(|n| n.pinned);
            let old = self
                .nodes
                .get_mut(idx)
                .and_then(Option::as_mut)
                .map(|n| std::mem::replace(&mut n.value, value));
            match (was_pinned, pinned) {
                (false, true) => self.pin_idx(idx),
                (true, false) => self.unpin_idx(idx),
                (false, false) => self.touch(idx),
                (true, true) => {}
            }
            return Ok(old);
        }

        if self.capacity == 0 {
            return Err(value);
        }
        if self.index.len() >= self.capacity && self.evict_lru().is_none() {
            return Err(value);
        }

        let idx = match self.freelist.pop() {
            Some(free_idx) => free_idx,
            None => {
                let next_idx = self.nodes.len();
                self.nodes.push(None);
                next_idx
            }
        };

        let shared_key: Arc<str> = Arc::from(key);
        self.nodes[idx] = Some(Node {
            key: Arc::clone(&shared_key),
            value,
            prev: None,
            next: None,
            pinned,
        });
        self.index.insert(shared_key, idx);
        if !pinned {
            self.push_front(idx);
        }
        Ok(None)
    }

    pub(super) fn remove(&mut self, key: &str) -> Option<V> {
        let idx = self.index.remove(key)?;
        let was_pinned = self
            .nodes
            .get(idx)
            .and_then(Option::as_ref)
            .is_some_and(|n| n.pinned);
        if !was_pinned {
            self.unlink(idx);
        }
        let node = self.nodes.get_mut(idx).and_then(Option::take)?;
        self.freelist.push(idx);
        Some(node.value)
    }

    pub(super) fn unpin(&mut self, key: &str) {
        if let Some(&idx) = self.index.get(key) {
            self.unpin_idx(idx);
        }
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &V> {
        self.nodes
            .iter()
            .filter_map(|slot| slot.as_ref().map(|n| &n.value))
    }

    fn evict_lru(&mut self) -> Option<(Arc<str>, V)> {
        // Invariant: `tail` only points to an unpinned node.
        let idx = self.tail?;
        self.unlink(idx);
        let node = self.nodes.get_mut(idx).and_then(Option::take)?;
        self.index.remove(node.key.as_ref());
        self.freelist.push(idx);
        Some((node.key, node.value))
    }

    fn touch(&mut self, idx: usize) {
        let is_pinned = self
            .nodes
            .get(idx)
            .and_then(Option::as_ref)
            .is_none_or(|n| n.pinned);
        if is_pinned || self.head == Some(idx) {
            return;
        }
        self.unlink(idx);
        self.push_front(idx);
    }

    fn pin_idx(&mut self, idx: usize) {
        self.unlink(idx);
        if let Some(node) = self.nodes.get_mut(idx).and_then(Option::as_mut) {
            node.pinned = true;
        }
    }

    fn unpin_idx(&mut self, idx: usize) {
        let is_pinned = self
            .nodes
            .get(idx)
            .and_then(Option::as_ref)
            .is_some_and(|n| n.pinned);
        if !is_pinned {
            return;
        }
        if let Some(node) = self.nodes.get_mut(idx).and_then(Option::as_mut) {
            node.pinned = false;
        }
        self.push_front(idx);
    }

    fn unlink(&mut self, idx: usize) {
        let Some(node) = self.nodes.get_mut(idx).and_then(Option::as_mut) else {
            return;
        };
        let prev = node.prev.take();
        let next = node.next.take();
        match prev {
            Some(p) => {
                if let Some(prev_node) = self.nodes.get_mut(p).and_then(Option::as_mut) {
                    prev_node.next = next;
                }
            }
            None => self.head = next,
        }
        match next {
            Some(n) => {
                if let Some(next_node) = self.nodes.get_mut(n).and_then(Option::as_mut) {
                    next_node.prev = prev;
                }
            }
            None => self.tail = prev,
        }
    }

    fn push_front(&mut self, idx: usize) {
        let old_head = self.head;
        if let Some(node) = self.nodes.get_mut(idx).and_then(Option::as_mut) {
            node.prev = None;
            node.next = old_head;
        }
        match old_head {
            Some(h) => {
                if let Some(head_node) = self.nodes.get_mut(h).and_then(Option::as_mut) {
                    head_node.prev = Some(idx);
                }
            }
            None => self.tail = Some(idx),
        }
        self.head = Some(idx);
    }
}

#[cfg(test)]
pub(super) fn assert_lru_invariants<V>(map: &BoundedLruMap<V>) {
    use std::collections::HashSet;

    assert!(map.index.len() <= map.capacity);
    assert_eq!(map.index.len() + map.freelist.len(), map.nodes.len());

    let mut live_indices = HashSet::new();
    let mut pinned_indices = HashSet::new();
    for (key, &idx) in &map.index {
        assert!(live_indices.insert(idx), "duplicate index {idx}");
        let node = map.nodes[idx].as_ref().expect("indexed slot must be Some");
        assert_eq!(&node.key, key);
        assert!(
            Arc::ptr_eq(&node.key, key),
            "node and index must share one Arc<str> allocation"
        );
        if node.pinned {
            assert_eq!(node.prev, None, "pinned node must have prev=None");
            assert_eq!(node.next, None, "pinned node must have next=None");
            pinned_indices.insert(idx);
        }
    }

    for &free_idx in &map.freelist {
        assert!(map.nodes[free_idx].is_none(), "freelist slot must be None");
        assert!(!live_indices.contains(&free_idx));
    }

    let mut forward = Vec::new();
    let mut cur = map.head;
    let mut prev = None;
    while let Some(idx) = cur {
        let node = map.nodes[idx].as_ref().expect("list node must be Some");
        assert!(!node.pinned, "pinned node must not be in evictable list");
        assert_eq!(node.prev, prev);
        forward.push(idx);
        assert!(
            forward.len() <= map.index.len(),
            "cycle detected in forward LRU walk"
        );
        prev = Some(idx);
        cur = node.next;
    }
    assert_eq!(prev, map.tail);

    let mut backward = Vec::new();
    let mut cur = map.tail;
    let mut next = None;
    while let Some(idx) = cur {
        let node = map.nodes[idx].as_ref().expect("list node must be Some");
        assert_eq!(node.next, next);
        backward.push(idx);
        assert!(
            backward.len() <= map.index.len(),
            "cycle detected in backward LRU walk"
        );
        next = Some(idx);
        cur = node.prev;
    }
    assert_eq!(next, map.head);
    backward.reverse();
    assert_eq!(forward, backward);
    assert_eq!(forward.len() + pinned_indices.len(), map.index.len());
}

#[cfg(test)]
mod tests {
    use super::*;

    const PINNED_COUNT: usize = 16;

    #[test]
    fn test_bounded_lru_capacity_10000_eviction_and_pinning() {
        // Arrange: 16 pinned inserted first, then 9,984 unpinned (total 10,000).
        assert_eq!(DEFAULT_CAPACITY, 10_000);
        let mut map = BoundedLruMap::new(DEFAULT_CAPACITY);
        for i in 0..PINNED_COUNT {
            assert!(map.insert(&format!("pinned-{i}"), i, true).is_ok());
        }
        let unpinned_count = DEFAULT_CAPACITY - PINNED_COUNT;
        for i in 0..unpinned_count {
            assert!(map.insert(&format!("ready-{i}"), i, false).is_ok());
        }
        assert_eq!(map.len(), DEFAULT_CAPACITY);
        assert_lru_invariants(&map);

        // Touch `ready-0` so `ready-1` becomes the least-recently-used evictable entry.
        assert_eq!(map.get_mut_and_touch("ready-0"), Some(&mut 0));

        // Act: insert the 10,001st bucket.
        assert!(map.insert("bucket-10001", 10_001, false).is_ok());

        // Assert: capacity stays 10,000, all 16 pinned and `ready-0` survive,
        // and `ready-1` was evicted.
        assert_eq!(map.len(), DEFAULT_CAPACITY);
        for i in 0..PINNED_COUNT {
            assert_eq!(map.get(&format!("pinned-{i}")), Some(&i));
        }
        assert_eq!(map.get("ready-0"), Some(&0));
        assert_eq!(map.get("ready-1"), None);
        assert_eq!(map.get("bucket-10001"), Some(&10_001));
        assert_lru_invariants(&map);
    }

    #[test]
    fn test_bounded_lru_pin_unpin_freelist_and_all_pinned() {
        // Arrange: capacity 3 with 2 pinned slots and 1 evictable slot.
        let mut map = BoundedLruMap::new(3);
        assert!(map.insert("a", 1, true).is_ok());
        assert!(map.insert("b", 2, true).is_ok());
        assert!(map.insert("c", 3, false).is_ok());
        assert_lru_invariants(&map);

        // Act & Assert: pinning `c` leaves zero evictable slots, so inserting `d` fails safely.
        assert_eq!(map.insert("c", 30, true), Ok(Some(3)));
        assert!(!map.can_insert_new());
        assert_eq!(map.insert("d", 4, false), Err(4));
        assert_lru_invariants(&map);

        // Unpin `a`, then insert `d`: `a` is evicted and its arena slot is reused via freelist.
        map.unpin("a");
        assert!(map.can_insert_new());
        assert!(map.insert("d", 4, false).is_ok());
        assert_eq!(map.get("a"), None);
        assert_eq!(map.get("d"), Some(&4));
        assert_eq!(map.nodes.len(), 3, "freelist should reuse freed arena slot");
        assert_lru_invariants(&map);

        // Remove pinned `b` and unpinned `d`, verifying freelist tracks both.
        assert_eq!(map.remove("b"), Some(2));
        assert_eq!(map.remove("d"), Some(4));
        assert_eq!(map.len(), 1);
        assert_eq!(map.freelist.len(), 2);
        assert_lru_invariants(&map);
    }

    #[test]
    fn test_bounded_lru_unlink_head_and_middle_nodes() {
        // Arrange: 3 unpinned nodes ordered MRU -> LRU as c -> b -> a.
        let mut map = BoundedLruMap::new(3);
        assert!(map.insert("a", 1, false).is_ok());
        assert!(map.insert("b", 2, false).is_ok());
        assert!(map.insert("c", 3, false).is_ok());
        assert_lru_invariants(&map);

        // Act & Assert: touch middle node `b` (unlinks with both prev and next),
        // giving b -> c -> a.
        assert_eq!(map.get_mut_and_touch("b"), Some(&mut 2));
        assert_lru_invariants(&map);

        // Remove middle node `c` (unlinks with both prev and next), giving b -> a.
        assert_eq!(map.remove("c"), Some(3));
        assert_lru_invariants(&map);

        // Re-insert `d` as head (d -> b -> a), then remove head `d` (unlinks
        // with prev = None and next = Some), leaving b -> a.
        assert!(map.insert("d", 4, false).is_ok());
        assert_lru_invariants(&map);
        assert_eq!(map.remove("d"), Some(4));
        assert_lru_invariants(&map);

        // Re-insert `e` (e -> b -> a), then insert `f` to verify `a` is LRU.
        assert!(map.insert("e", 5, false).is_ok());
        assert!(map.insert("f", 6, false).is_ok());
        assert_eq!(map.get("a"), None);
        assert_eq!(map.get("b"), Some(&2));
        assert_eq!(map.get("e"), Some(&5));
        assert_eq!(map.get("f"), Some(&6));
        assert_lru_invariants(&map);
    }

    #[test]
    fn test_bounded_lru_zero_capacity_and_values_iter() {
        // Arrange.
        let mut zero = BoundedLruMap::new(0);
        let mut map = BoundedLruMap::new(2);

        // Act & Assert: zero capacity refuses all inserts safely.
        assert!(!zero.can_insert_new());
        assert_eq!(zero.insert("a", 1, false), Err(1));
        assert_eq!(zero.len(), 0);
        assert_lru_invariants(&zero);

        // `get_mut` and `values` expose stored values without panicking.
        assert!(map.insert("x", 10, true).is_ok());
        assert!(map.insert("y", 20, false).is_ok());
        if let Some(v) = map.get_mut("x") {
            *v = 11;
        }
        let mut vals: Vec<i32> = map.values().copied().collect();
        vals.sort_unstable();
        assert_eq!(vals, vec![11, 20]);
        assert_lru_invariants(&map);
    }

    #[test]
    fn test_bounded_lru_existing_key_pin_state_transitions() {
        // Arrange: 3 entries where `a` is pinned and `b` -> `c` are unpinned
        // (`c` is MRU, `b` is LRU).
        let mut map = BoundedLruMap::new(3);
        assert!(map.insert("a", 1, true).is_ok());
        assert!(map.insert("b", 2, false).is_ok());
        assert!(map.insert("c", 3, false).is_ok());
        assert_lru_invariants(&map);

        // Act & Assert: `(true, true)` updates a pinned entry in place.
        assert_eq!(map.insert("a", 10, true), Ok(Some(1)));
        assert_eq!(map.get("a"), Some(&10));
        assert_lru_invariants(&map);

        // `(false, false)` updates LRU `b` in place and promotes it to MRU
        // (`b` -> `c`), making `c` the LRU entry.
        assert_eq!(map.insert("b", 20, false), Ok(Some(2)));
        assert_lru_invariants(&map);

        // `(true, false)` unpins `a` and pushes it to MRU (`a` -> `b` -> `c`).
        assert_eq!(map.insert("a", 100, false), Ok(Some(10)));
        assert_lru_invariants(&map);

        // Inserting `d` evicts `c` (LRU), confirming `a` and `b` are MRU.
        assert_eq!(map.insert("d", 4, false), Ok(None));
        assert_eq!(map.get("c"), None);
        assert_eq!(map.get("a"), Some(&100));
        assert_eq!(map.get("b"), Some(&20));
        assert_eq!(map.get("d"), Some(&4));
        assert_lru_invariants(&map);
    }
}
