use std::collections::{BTreeMap, VecDeque, btree_map, vec_deque};

/// Requests arrive in increasing client-bidirectional stream-ID order (stride
/// four). Reuse indexed slots for ordinary dense windows. A stalled old request
/// can make the ID span grow indefinitely: fall back to a tree before the span
/// exceeds twice the high-water live count, bounding storage by concurrency.
pub(super) struct Requests<T> {
    storage: Storage<T>,
    len: usize,
    high_water: usize,
}

enum Storage<T> {
    Dense {
        base: u64,
        slots: VecDeque<Option<T>>,
    },
    Sparse(BTreeMap<u64, T>),
}

impl<T> Requests<T> {
    pub(super) fn new() -> Self {
        Self {
            storage: Storage::Dense {
                base: 0,
                slots: VecDeque::new(),
            },
            len: 0,
            high_water: 0,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.len
    }

    pub(super) fn insert(&mut self, id: u64, value: T) {
        debug_assert_eq!(id & 3, 0);
        self.high_water = self.high_water.max(self.len + 1);
        match &mut self.storage {
            Storage::Dense { base, slots } => {
                if slots.is_empty() {
                    *base = id;
                }
                debug_assert!(id >= *base);
                let index = usize::try_from((id - *base) / 4).unwrap_or(usize::MAX);
                debug_assert!(index >= slots.len());
                if index < self.high_water.saturating_mul(2) {
                    slots.resize_with(index, || None);
                    slots.push_back(Some(value));
                } else {
                    let mut tree: BTreeMap<_, _> = slots
                        .drain(..)
                        .enumerate()
                        .filter_map(|(i, slot)| slot.map(|s| (*base + 4 * i as u64, s)))
                        .collect();
                    tree.insert(id, value);
                    self.storage = Storage::Sparse(tree);
                }
            }
            Storage::Sparse(tree) => {
                let previous = tree.insert(id, value);
                debug_assert!(previous.is_none());
            }
        }
        self.len += 1;
    }

    pub(super) fn get_mut(&mut self, id: u64) -> Option<&mut T> {
        if id & 3 != 0 {
            return None;
        }
        match &mut self.storage {
            Storage::Dense { base, slots } => slots
                .get_mut(usize::try_from(id.checked_sub(*base)? / 4).ok()?)?
                .as_mut(),
            Storage::Sparse(tree) => tree.get_mut(&id),
        }
    }

    pub(super) fn remove(&mut self, id: u64) -> Option<T> {
        if id & 3 != 0 {
            return None;
        }
        let value = match &mut self.storage {
            Storage::Dense { base, slots } => {
                let value = slots
                    .get_mut(usize::try_from(id.checked_sub(*base)? / 4).ok()?)?
                    .take()?;
                // Each retired prefix slot is visited once; survivors never move.
                while slots.front().is_some_and(Option::is_none) {
                    slots.pop_front();
                    if !slots.is_empty() {
                        *base += 4;
                    }
                }
                value
            }
            Storage::Sparse(tree) => tree.remove(&id)?,
        };
        self.len -= 1;
        Some(value)
    }

    pub(super) fn clear(&mut self) {
        match &mut self.storage {
            Storage::Dense { slots, .. } => slots.clear(),
            Storage::Sparse(tree) => tree.clear(),
        }
        self.len = 0;
    }

    pub(super) fn iter(&self) -> Iter<'_, T> {
        self.iter_from(0)
    }

    /// Inclusive lower bound, including non-aligned bounds; HTTP/3 GOAWAY
    /// rejects the named request itself, unlike HTTP/2's last-accepted ID.
    pub(super) fn iter_from(&self, first: u64) -> Iter<'_, T> {
        match &self.storage {
            Storage::Dense { base, slots } => {
                let delta = first.saturating_sub(*base);
                let skip = usize::try_from(delta / 4 + u64::from(delta % 4 != 0))
                    .unwrap_or(usize::MAX)
                    .min(slots.len());
                Iter::Dense {
                    base: *base,
                    offset: skip,
                    iter: slots.range(skip..).enumerate(),
                }
            }
            Storage::Sparse(tree) => Iter::Sparse(tree.range(first..)),
        }
    }

    pub(super) fn iter_mut(&mut self) -> IterMut<'_, T> {
        match &mut self.storage {
            Storage::Dense { base, slots } => IterMut::Dense {
                base: *base,
                iter: slots.iter_mut().enumerate(),
            },
            Storage::Sparse(tree) => IterMut::Sparse(tree.iter_mut()),
        }
    }
}

pub(super) enum Iter<'a, T> {
    Dense {
        base: u64,
        offset: usize,
        iter: std::iter::Enumerate<vec_deque::Iter<'a, Option<T>>>,
    },
    Sparse(btree_map::Range<'a, u64, T>),
}
impl<'a, T> Iterator for Iter<'a, T> {
    type Item = (u64, &'a T);
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Dense { base, offset, iter } => iter
                .find_map(|(i, slot)| slot.as_ref().map(|s| (*base + 4 * (*offset + i) as u64, s))),
            Self::Sparse(iter) => iter.next().map(|(&id, value)| (id, value)),
        }
    }
}

pub(super) enum IterMut<'a, T> {
    Dense {
        base: u64,
        iter: std::iter::Enumerate<vec_deque::IterMut<'a, Option<T>>>,
    },
    Sparse(btree_map::IterMut<'a, u64, T>),
}
impl<'a, T> Iterator for IterMut<'a, T> {
    type Item = (u64, &'a mut T);
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Dense { base, iter } => {
                iter.find_map(|(i, slot)| slot.as_mut().map(|s| (*base + 4 * i as u64, s)))
            }
            Self::Sparse(iter) => iter.next().map(|(&id, value)| (id, value)),
        }
    }
}

#[cfg(test)]
impl<T> Requests<T> {
    pub(super) fn tree_oracle() -> Self {
        Self {
            storage: Storage::Sparse(BTreeMap::new()),
            len: 0,
            high_water: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_matches(slots: &mut Requests<u64>, tree: &BTreeMap<u64, u64>) {
        assert_eq!(slots.len(), tree.len());
        assert_eq!(
            slots.iter().map(|(id, &v)| (id, v)).collect::<Vec<_>>(),
            tree.iter().map(|(&id, &v)| (id, v)).collect::<Vec<_>>()
        );
        for (&id, &v) in tree {
            assert_eq!(slots.get_mut(id).copied(), Some(v));
            for wrong in 1..4 {
                assert!(slots.get_mut(id + wrong).is_none());
                assert!(slots.remove(id + wrong).is_none());
            }
        }
        if let Storage::Dense { slots: deque, .. } = &slots.storage {
            assert!(deque.len() <= slots.high_water * 2);
            assert!(deque.capacity() <= (slots.high_water * 2).max(4).next_power_of_two());
            assert!(deque.is_empty() || deque.front().unwrap().is_some());
        }
    }

    #[test]
    fn wrapped_dense_slots_reuse_capacity_and_preserve_order() {
        let mut s = Requests::new();
        let mut tree = BTreeMap::new();
        for id in (0..128).step_by(4) {
            s.insert(id, id);
            tree.insert(id, id);
        }
        let capacity = match &s.storage {
            Storage::Dense { slots, .. } => slots.capacity(),
            _ => unreachable!(),
        };
        for id in (128..40000).step_by(4) {
            assert_eq!(s.remove(id - 128), tree.remove(&(id - 128)));
            s.insert(id, id);
            tree.insert(id, id);
            assert_matches(&mut s, &tree);
        }
        assert!(matches!(&s.storage, Storage::Dense { slots, .. } if slots.capacity() == capacity));
    }

    #[test]
    fn pinned_oldest_falls_back_without_unbounded_id_storage() {
        let mut s = Requests::new();
        s.insert(0, 99);
        for id in (4..200000).step_by(4) {
            s.insert(id, id);
            assert_eq!(s.remove(id), Some(id));
            assert_eq!(s.get_mut(0), Some(&mut 99));
            assert_eq!(s.len(), 1);
        }
        assert!(matches!(&s.storage, Storage::Sparse(t) if t.len() == 1));
        s.clear();
        s.insert(200000, 42);
        assert_eq!(s.remove(200000), Some(42));
    }

    #[test]
    fn boundaries_sparse_ids_and_inclusive_ranges_match_tree() {
        for top in [(1u64 << 62) - 4, u64::MAX - 3] {
            for sparse in [false, true] {
                let mut s = if sparse {
                    Requests::tree_oracle()
                } else {
                    Requests::new()
                };
                let mut tree = BTreeMap::new();
                for id in [top - 12, top - 8, top - 4, top] {
                    s.insert(id, id);
                    tree.insert(id, id);
                }
                s.remove(top - 8);
                tree.remove(&(top - 8));
                for bound in [
                    0,
                    top - 13,
                    top - 12,
                    top - 11,
                    top - 8,
                    top - 7,
                    top,
                    top + 1,
                    top + 3,
                ] {
                    assert_eq!(
                        s.iter_from(bound)
                            .map(|(id, &v)| (id, v))
                            .collect::<Vec<_>>(),
                        tree.range(bound..)
                            .map(|(&id, &v)| (id, v))
                            .collect::<Vec<_>>()
                    );
                }
                assert_matches(&mut s, &tree);
                for id in tree.keys() {
                    assert_eq!(s.remove(*id), Some(*id));
                }
                assert_eq!(s.len(), 0);
                s.insert(top, 7);
                assert_eq!(s.remove(top), Some(7));
            }
        }
        let mut s = Requests::new();
        s.insert(0, 1);
        s.insert(u64::MAX - 3, 2);
        assert_eq!(
            s.iter().map(|(id, &v)| (id, v)).collect::<Vec<_>>(),
            vec![(0, 1), (u64::MAX - 3, 2)]
        );
    }

    #[test]
    fn differential_lifecycle_and_mutable_scans() {
        for seed in 1..=8u64 {
            let mut rng = seed;
            let mut s = Requests::new();
            let mut tree = BTreeMap::new();
            let mut next = 0;
            for step in 0..20000 {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                match rng % 9 {
                    0..=3 if tree.len() < 64 => {
                        s.insert(next, rng);
                        tree.insert(next, rng);
                        next += 4;
                    }
                    4..=6 => {
                        let id = if tree.is_empty() {
                            0
                        } else {
                            *tree.keys().nth((rng as usize) % tree.len()).unwrap()
                        };
                        assert_eq!(s.remove(id), tree.remove(&id));
                        assert_eq!(s.remove(id), None);
                    }
                    7 => {
                        let bound = (rng % (next + 1)).saturating_sub(4);
                        let ids: Vec<_> = s.iter_from(bound).map(|(id, _)| id).collect();
                        assert_eq!(
                            ids,
                            tree.range(bound..).map(|(&id, _)| id).collect::<Vec<_>>()
                        );
                        for id in ids {
                            assert_eq!(s.remove(id), tree.remove(&id));
                        }
                    }
                    _ => {
                        for (_, v) in s.iter_mut() {
                            *v ^= rng;
                        }
                        for v in tree.values_mut() {
                            *v ^= rng;
                        }
                    }
                }
                if step % 997 == 0 {
                    s.clear();
                    tree.clear();
                }
                assert_matches(&mut s, &tree);
            }
        }
    }
}
