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
    /// Creates an empty map holding at most `capacity` entries.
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

    /// Returns the total number of stored entries, including pinned entries.
    pub(super) fn len(&self) -> usize {
        self.index.len()
    }

    /// Returns a shared reference to the value for `key` without updating recency.
    pub(super) fn get(&self, key: &str) -> Option<&V> {
        let &idx = self.index.get(key)?;
        self.node(idx).map(|n| &n.value)
    }

    /// Returns a mutable reference to the value for `key` without updating recency.
    pub(super) fn get_mut(&mut self, key: &str) -> Option<&mut V> {
        let &idx = self.index.get(key)?;
        self.node_mut(idx).map(|n| &mut n.value)
    }

    /// Returns a mutable reference to the value for `key` and promotes it to MRU if unpinned.
    pub(super) fn get_mut_and_touch(&mut self, key: &str) -> Option<&mut V> {
        let &idx = self.index.get(key)?;
        self.touch(idx);
        self.node_mut(idx).map(|n| &mut n.value)
    }

    /// Reports whether a new key can be inserted into free capacity or by evicting LRU.
    pub(super) fn can_insert_new(&self) -> bool {
        self.capacity > 0 && (self.index.len() < self.capacity || self.tail.is_some())
    }

    /// Inserts or replaces `key` as a pinned entry excluded from LRU eviction.
    ///
    /// Returns `Ok(Some(old))` when replacing an existing key, `Ok(None)` when
    /// inserting a new key (evicting the LRU unpinned entry if at capacity),
    /// or `Err(value)` when capacity is zero or all slots are pinned.
    pub(super) fn insert_pinned(&mut self, key: &str, value: V) -> Result<Option<V>, V> {
        if let Some(&idx) = self.index.get(key) {
            let (was_pinned, old) = match self.node_mut(idx) {
                Some(node) => (node.pinned, Some(std::mem::replace(&mut node.value, value))),
                None => (false, None),
            };
            if !was_pinned {
                self.pin_idx(idx);
            }
            return Ok(old);
        }

        if self.capacity == 0 {
            return Err(value);
        }
        if self.index.len() >= self.capacity && !self.evict_lru() {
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
            pinned: true,
        });
        self.index.insert(shared_key, idx);
        Ok(None)
    }

    /// Inserts or replaces `key` as an unpinned MRU entry.
    ///
    /// Returns `Ok(Some(old))` when replacing an existing key, `Ok(None)` when
    /// inserting a new key (evicting the LRU unpinned entry if at capacity),
    /// or `Err(value)` when capacity is zero or all slots are pinned.
    #[cfg(test)]
    pub(super) fn insert(&mut self, key: &str, value: V) -> Result<Option<V>, V> {
        let old = self.insert_pinned(key, value)?;
        self.unpin(key);
        Ok(old)
    }

    /// Removes `key` from the map and returns its value, freeing its arena slot.
    pub(super) fn remove(&mut self, key: &str) -> Option<V> {
        let idx = self.index.remove(key)?;
        let was_pinned = self.node(idx).is_some_and(|n| n.pinned);
        if !was_pinned {
            self.unlink(idx);
        }
        let node = self.nodes.get_mut(idx).and_then(Option::take)?;
        self.freelist.push(idx);
        Some(node.value)
    }

    /// Marks `key` as unpinned and pushes it to the MRU front of the eviction list.
    ///
    /// No-op when `key` is absent or already unpinned, without promoting
    /// already-unpinned entries to MRU.
    pub(super) fn unpin(&mut self, key: &str) {
        if let Some(&idx) = self.index.get(key) {
            self.unpin_idx(idx);
        }
    }

    /// Iterates over all stored values in arbitrary arena order, including pinned entries.
    pub(super) fn values(&self) -> impl Iterator<Item = &V> {
        self.nodes
            .iter()
            .filter_map(|slot| slot.as_ref().map(|n| &n.value))
    }

    fn node(&self, idx: usize) -> Option<&Node<V>> {
        self.nodes.get(idx).and_then(Option::as_ref)
    }

    fn node_mut(&mut self, idx: usize) -> Option<&mut Node<V>> {
        self.nodes.get_mut(idx).and_then(Option::as_mut)
    }

    fn evict_lru(&mut self) -> bool {
        // Invariant: `tail` only points to an unpinned node.
        let Some(idx) = self.tail else {
            return false;
        };
        self.unlink(idx);
        let Some(node) = self.nodes.get_mut(idx).and_then(Option::take) else {
            return false;
        };
        self.index.remove(node.key.as_ref());
        self.freelist.push(idx);
        true
    }

    fn touch(&mut self, idx: usize) {
        let is_pinned = self.node(idx).is_none_or(|n| n.pinned);
        if is_pinned || self.head == Some(idx) {
            return;
        }
        self.unlink(idx);
        self.push_front(idx);
    }

    fn pin_idx(&mut self, idx: usize) {
        self.unlink(idx);
        if let Some(node) = self.node_mut(idx) {
            node.pinned = true;
        }
    }

    fn unpin_idx(&mut self, idx: usize) {
        let Some(node) = self.node_mut(idx) else {
            return;
        };
        if !node.pinned {
            return;
        }
        node.pinned = false;
        self.push_front(idx);
    }

    fn unlink(&mut self, idx: usize) {
        let node = self.node_mut(idx);
        debug_assert!(node.is_some(), "unlink called on empty slot {idx}");
        let Some(node) = node else {
            return;
        };
        debug_assert!(!node.pinned, "unlink called on pinned slot {idx}");
        if node.pinned {
            return;
        }
        let prev = node.prev.take();
        let next = node.next.take();
        match prev {
            Some(p) => {
                if let Some(prev_node) = self.node_mut(p) {
                    prev_node.next = next;
                }
            }
            None => self.head = next,
        }
        match next {
            Some(n) => {
                if let Some(next_node) = self.node_mut(n) {
                    next_node.prev = prev;
                }
            }
            None => self.tail = prev,
        }
    }

    fn push_front(&mut self, idx: usize) {
        let old_head = self.head;
        let node = self.node_mut(idx);
        debug_assert!(node.is_some(), "push_front called on empty slot {idx}");
        let Some(node) = node else {
            return;
        };
        debug_assert!(!node.pinned, "push_front called on pinned slot {idx}");
        if node.pinned {
            return;
        }
        node.prev = None;
        node.next = old_head;
        match old_head {
            Some(h) => {
                if let Some(head_node) = self.node_mut(h) {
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
    assert!(map.nodes.len() <= map.capacity);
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

    let mut free_indices = HashSet::new();
    for &free_idx in &map.freelist {
        assert!(
            free_indices.insert(free_idx),
            "duplicate freelist index {free_idx}"
        );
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

    fn lru_order<V>(map: &BoundedLruMap<V>) -> Vec<&str> {
        let mut order = Vec::new();
        let mut cur = map.head;
        while let Some(idx) = cur {
            let node = map.nodes[idx].as_ref().expect("list node must be Some");
            order.push(node.key.as_ref());
            assert!(
                order.len() <= map.index.len(),
                "cycle detected in lru_order walk"
            );
            cur = node.next;
        }
        order
    }

    #[test]
    fn test_bounded_lru_capacity_10000_eviction_and_pinning() {
        // Arrange: 16 pinned inserted first, then 9,984 unpinned (total 10,000).
        assert_eq!(DEFAULT_CAPACITY, 10_000);
        let mut map = BoundedLruMap::new(DEFAULT_CAPACITY);
        for i in 0..PINNED_COUNT {
            assert!(map.insert_pinned(&format!("pinned-{i}"), i).is_ok());
        }
        let unpinned_count = DEFAULT_CAPACITY - PINNED_COUNT;
        for i in 0..unpinned_count {
            assert!(map.insert(&format!("ready-{i}"), i).is_ok());
        }
        assert_eq!(map.len(), DEFAULT_CAPACITY);
        assert_lru_invariants(&map);

        // Touch `ready-0` so `ready-1` becomes the least-recently-used evictable entry.
        assert_eq!(map.get_mut_and_touch("ready-0"), Some(&mut 0));

        // Act: insert the 10,001st bucket.
        assert!(map.insert("bucket-10001", 10_001).is_ok());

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
        // Arrange: capacity 3 starts empty (`tail == None`), then fills with 2
        // pinned slots (still `tail == None`) and 1 evictable slot.
        let mut map = BoundedLruMap::new(3);
        assert!(map.can_insert_new());
        assert!(map.insert_pinned("a", 1).is_ok());
        assert!(map.insert_pinned("b", 2).is_ok());
        assert!(map.can_insert_new());
        assert!(map.insert("c", 3).is_ok());
        assert_lru_invariants(&map);

        // Act & Assert: pinning `c` leaves zero evictable slots, so inserting `d` fails safely.
        assert_eq!(map.insert_pinned("c", 30), Ok(Some(3)));
        assert!(!map.can_insert_new());
        assert_eq!(map.insert("d", 4), Err(4));
        assert_lru_invariants(&map);

        // Unpin `a`, then insert `d`: `a` is evicted and its arena slot is reused via freelist.
        map.unpin("a");
        assert!(map.can_insert_new());
        assert!(map.insert("d", 4).is_ok());
        assert_eq!(map.get("a"), None);
        assert_eq!(map.get("d"), Some(&4));
        assert_eq!(map.nodes.len(), 3, "freelist should reuse freed arena slot");
        assert_lru_invariants(&map);

        // Remove pinned `b` and unpinned `d`, verifying invariants after each removal.
        assert_eq!(map.remove("b"), Some(2));
        assert_lru_invariants(&map);
        assert_eq!(map.remove("d"), Some(4));
        assert_eq!(map.len(), 1);
        assert_eq!(map.freelist.len(), 2);
        assert_lru_invariants(&map);
    }

    #[test]
    fn test_bounded_lru_insert_pinned_at_full_capacity() {
        // Arrange: full map with 3 unpinned entries (MRU -> LRU: c -> b -> a).
        let mut map = BoundedLruMap::new(3);
        assert!(map.insert("a", 1).is_ok());
        assert!(map.insert("b", 2).is_ok());
        assert!(map.insert("c", 3).is_ok());
        assert_eq!(lru_order(&map), vec!["c", "b", "a"]);

        // Act: insert a new pinned entry when at full capacity.
        assert_eq!(map.insert_pinned("p", 99), Ok(None));

        // Assert: LRU `a` is evicted, its slot is reused, and `p` stays out of the eviction list.
        assert_eq!(map.len(), 3);
        assert_eq!(
            map.nodes.len(),
            3,
            "pinned insert should reuse evicted slot"
        );
        assert_eq!(map.get("a"), None);
        assert_eq!(map.get("p"), Some(&99));
        assert_eq!(lru_order(&map), vec!["c", "b"]);
        assert_lru_invariants(&map);
    }

    #[test]
    fn test_bounded_lru_pin_unpinned_middle_entry() {
        // Arrange: 3 unpinned entries (MRU -> LRU: c -> b -> a).
        let mut map = BoundedLruMap::new(3);
        assert!(map.insert("a", 1).is_ok());
        assert!(map.insert("b", 2).is_ok());
        assert!(map.insert("c", 3).is_ok());
        assert_eq!(lru_order(&map), vec!["c", "b", "a"]);

        // Act: pin middle unpinned entry `b` while both neighbours remain unpinned.
        assert_eq!(map.insert_pinned("b", 20), Ok(Some(2)));

        // Assert: `b` is unlinked cleanly and `c -> a` remain linked.
        assert_eq!(map.get("b"), Some(&20));
        assert_eq!(lru_order(&map), vec!["c", "a"]);
        assert_lru_invariants(&map);
    }

    #[test]
    fn test_bounded_lru_unlink_head_and_middle_nodes() {
        // Arrange: 3 unpinned nodes ordered MRU -> LRU as c -> b -> a.
        let mut map = BoundedLruMap::new(3);
        assert!(map.insert("a", 1).is_ok());
        assert!(map.insert("b", 2).is_ok());
        assert!(map.insert("c", 3).is_ok());
        assert_lru_invariants(&map);

        // Act & Assert: touch middle node `b` (unlinks with both prev and next),
        // giving b -> c -> a.
        assert_eq!(map.get_mut_and_touch("b"), Some(&mut 2));
        assert_eq!(lru_order(&map), vec!["b", "c", "a"]);
        assert_lru_invariants(&map);

        // Remove middle node `c` (unlinks with both prev and next), giving b -> a.
        assert_eq!(map.remove("c"), Some(3));
        assert_eq!(lru_order(&map), vec!["b", "a"]);
        assert_lru_invariants(&map);

        // Re-insert `d` as head (d -> b -> a), then remove head `d` (unlinks
        // with prev = None and next = Some), leaving b -> a.
        assert!(map.insert("d", 4).is_ok());
        assert_eq!(lru_order(&map), vec!["d", "b", "a"]);
        assert_lru_invariants(&map);
        assert_eq!(map.remove("d"), Some(4));
        assert_eq!(lru_order(&map), vec!["b", "a"]);
        assert_lru_invariants(&map);

        // Re-insert `e` (e -> b -> a), then insert `f` to verify `a` is LRU.
        assert!(map.insert("e", 5).is_ok());
        assert!(map.insert("f", 6).is_ok());
        assert_eq!(map.get("a"), None);
        assert_eq!(map.get("b"), Some(&2));
        assert_eq!(map.get("e"), Some(&5));
        assert_eq!(map.get("f"), Some(&6));
        assert_eq!(lru_order(&map), vec!["f", "e", "b"]);
        assert_lru_invariants(&map);
    }

    #[test]
    fn test_bounded_lru_touch_and_unpin_noops() {
        // Arrange: pinned `p` plus unpinned MRU -> LRU `b` -> `a`.
        let mut map = BoundedLruMap::new(4);
        assert!(map.insert_pinned("p", 1).is_ok());
        assert!(map.insert("a", 2).is_ok());
        assert!(map.insert("b", 3).is_ok());
        assert_eq!(lru_order(&map), vec!["b", "a"]);

        // Act & Assert: touching a pinned entry keeps it pinned and leaves order unchanged.
        assert_eq!(map.get_mut_and_touch("p"), Some(&mut 1));
        assert_eq!(lru_order(&map), vec!["b", "a"]);
        assert_lru_invariants(&map);

        // Touching the current MRU head is a no-op.
        assert_eq!(map.get_mut_and_touch("b"), Some(&mut 3));
        assert_eq!(lru_order(&map), vec!["b", "a"]);
        assert_lru_invariants(&map);

        // Unpinning an already-unpinned LRU entry or a missing key is a no-op.
        map.unpin("a");
        assert_eq!(lru_order(&map), vec!["b", "a"]);
        assert_lru_invariants(&map);
        map.unpin("missing");
        assert_eq!(lru_order(&map), vec!["b", "a"]);
        assert_lru_invariants(&map);
    }

    #[test]
    fn test_bounded_lru_get_and_get_mut_do_not_update_recency() {
        // Arrange: 2 unpinned entries (MRU -> LRU: b -> a).
        let mut map = BoundedLruMap::new(3);
        assert!(map.insert("a", 1).is_ok());
        assert!(map.insert("b", 2).is_ok());
        assert_eq!(lru_order(&map), vec!["b", "a"]);

        // Act & Assert: neither `get` nor `get_mut` promotes LRU entry `a`.
        assert_eq!(map.get("a"), Some(&1));
        assert_eq!(lru_order(&map), vec!["b", "a"]);
        if let Some(v) = map.get_mut("a") {
            *v = 10;
        }
        assert_eq!(map.get("a"), Some(&10));
        assert_eq!(lru_order(&map), vec!["b", "a"]);
        assert_lru_invariants(&map);
    }

    #[test]
    fn test_bounded_lru_zero_capacity_and_values_iter() {
        // Arrange.
        let mut zero = BoundedLruMap::new(0);
        let mut map = BoundedLruMap::new(2);

        // Act & Assert: zero capacity refuses all inserts safely.
        assert!(!zero.can_insert_new());
        assert_eq!(zero.insert("a", 1), Err(1));
        assert_eq!(zero.insert_pinned("a", 1), Err(1));
        assert_eq!(zero.len(), 0);
        assert_lru_invariants(&zero);

        // `get_mut` and `values` expose stored values without panicking.
        assert!(map.insert_pinned("x", 10).is_ok());
        assert!(map.insert("y", 20).is_ok());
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
        // Arrange: 3 entries where `a` is pinned and MRU -> LRU is `c` -> `b`.
        let mut map = BoundedLruMap::new(3);
        assert!(map.insert_pinned("a", 1).is_ok());
        assert!(map.insert("b", 2).is_ok());
        assert!(map.insert("c", 3).is_ok());
        assert_eq!(lru_order(&map), vec!["c", "b"]);
        assert_lru_invariants(&map);

        // Act & Assert: `insert_pinned` on an already-pinned entry updates it
        // in place without unpinning it.
        assert_eq!(map.insert_pinned("a", 10), Ok(Some(1)));
        assert_eq!(map.get("a"), Some(&10));
        assert_eq!(lru_order(&map), vec!["c", "b"]);
        assert_lru_invariants(&map);

        // `insert` on unpinned LRU `b` updates it in place and promotes it to
        // MRU (`b` -> `c`), making `c` the LRU entry.
        assert_eq!(map.insert("b", 20), Ok(Some(2)));
        assert_eq!(lru_order(&map), vec!["b", "c"]);
        assert_lru_invariants(&map);

        // `insert` on pinned `a` unpins it and pushes it to MRU (`a` -> `b` -> `c`).
        assert_eq!(map.insert("a", 100), Ok(Some(10)));
        assert_eq!(lru_order(&map), vec!["a", "b", "c"]);
        assert_lru_invariants(&map);

        // Inserting `d` evicts `c` (LRU), leaving `d` -> `a` -> `b`.
        assert_eq!(map.insert("d", 4), Ok(None));
        assert_eq!(map.get("c"), None);
        assert_eq!(map.get("a"), Some(&100));
        assert_eq!(map.get("b"), Some(&20));
        assert_eq!(map.get("d"), Some(&4));
        assert_eq!(lru_order(&map), vec!["d", "a", "b"]);
        assert_lru_invariants(&map);
    }
}
