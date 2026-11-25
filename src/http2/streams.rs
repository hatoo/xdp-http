use std::collections::{BTreeMap, VecDeque};

/// Live requests inserted in increasing, odd stream-ID order. Ordinary windows
/// use reusable, directly indexed slots. A peer can hold an old request open
/// while arbitrarily many newer ones finish: switch to a tree in that case so
/// storage stays bounded by concurrency, not the connection's lifetime.
pub(super) struct Streams<T> {
    storage: Storage<T>,
    len: usize,
    high_water: usize,
}

enum Storage<T> {
    Dense {
        base: u32,
        slots: VecDeque<Option<T>>,
    },
    Sparse(BTreeMap<u32, T>),
}

impl<T> Streams<T> {
    pub(super) fn new() -> Self {
        Self {
            storage: Storage::Dense {
                base: 1,
                slots: VecDeque::new(),
            },
            len: 0,
            high_water: 0,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.len
    }

    pub(super) fn insert(&mut self, id: u32, value: T) {
        debug_assert!(id & 1 == 1);
        self.high_water = self.high_water.max(self.len + 1);
        match &mut self.storage {
            Storage::Dense { base, slots } => {
                if slots.is_empty() {
                    *base = id;
                }
                debug_assert!(id >= *base);
                let index = ((id - *base) / 2) as usize;
                debug_assert!(index >= slots.len());
                if index < self.high_water.saturating_mul(2) {
                    slots.resize_with(index, || None);
                    slots.push_back(Some(value));
                } else {
                    let mut tree: BTreeMap<_, _> = slots
                        .drain(..)
                        .enumerate()
                        .filter_map(|(i, slot)| slot.map(|s| (*base + 2 * i as u32, s)))
                        .collect();
                    tree.insert(id, value);
                    self.storage = Storage::Sparse(tree);
                }
            }
            Storage::Sparse(tree) if tree.is_empty() => {
                // A slow request can make one window sparse without making
                // later windows sparse. Once it drains, recover reusable slots
                // on the next insert without moving any live requests.
                let mut slots = VecDeque::new();
                slots.push_back(Some(value));
                self.storage = Storage::Dense { base: id, slots };
            }
            Storage::Sparse(tree) => {
                let previous = tree.insert(id, value);
                debug_assert!(previous.is_none());
            }
        }
        self.len += 1;
    }

    pub(super) fn get_mut(&mut self, id: u32) -> Option<&mut T> {
        if id & 1 == 0 {
            return None;
        }
        match &mut self.storage {
            Storage::Dense { base, slots } => slots
                .get_mut((id.checked_sub(*base)? / 2) as usize)?
                .as_mut(),
            Storage::Sparse(tree) => tree.get_mut(&id),
        }
    }

    pub(super) fn first(&self) -> Option<(u32, &T)> {
        match &self.storage {
            Storage::Dense { base, slots } => Some((*base, slots.front()?.as_ref()?)),
            Storage::Sparse(tree) => tree.first_key_value().map(|(&id, value)| (id, value)),
        }
    }

    pub(super) fn remove(&mut self, id: u32) -> Option<T> {
        if id & 1 == 0 {
            return None;
        }
        let value = match &mut self.storage {
            Storage::Dense { base, slots } => {
                let value = slots
                    .get_mut((id.checked_sub(*base)? / 2) as usize)?
                    .take()?;
                // Each empty slot is visited at most once. No surviving stream
                // moves when the prefix retires, including a wrapped deque.
                while slots.front().is_some_and(Option::is_none) {
                    slots.pop_front();
                    *base += 2;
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

    pub(super) fn remove_after(&mut self, last: u32) -> usize {
        let removed = match &mut self.storage {
            Storage::Dense { base, slots } => {
                let keep = last
                    .checked_sub(*base)
                    .map_or(0, |offset| (offset / 2) as usize + 1);
                let mut removed = 0;
                while slots.len() > keep {
                    removed += usize::from(slots.pop_back().unwrap().is_some());
                }
                removed
            }
            Storage::Sparse(tree) => {
                let mut removed = 0;
                while tree.last_key_value().is_some_and(|(&id, _)| id > last) {
                    tree.pop_last();
                    removed += 1;
                }
                removed
            }
        };
        self.len -= removed;
        removed
    }
}

#[cfg(test)]
#[path = "stream_recovery_tests.rs"]
mod recovery_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_matches(slots: &mut Streams<u64>, model: &BTreeMap<u32, u64>) {
        assert_eq!(slots.len(), model.len());
        assert_eq!(
            slots.first(),
            model.first_key_value().map(|(&id, s)| (id, s))
        );
        for (&id, &value) in model {
            assert_eq!(slots.get_mut(id).copied(), Some(value));
        }
        if let Storage::Dense { slots: deque, .. } = &slots.storage {
            assert!(deque.len() <= slots.high_water * 2);
            assert_eq!(deque.iter().filter(|s| s.is_some()).count(), slots.len());
            assert!(deque.is_empty() || deque.front().unwrap().is_some());
        }
    }

    #[test]
    fn wrapped_slots_preserve_live_values_and_reuse_capacity() {
        let mut slots = Streams::new();
        let mut model = BTreeMap::new();
        for id in (1..64).step_by(2) {
            slots.insert(id, id as u64);
            model.insert(id, id as u64);
        }
        let capacity = match &slots.storage {
            Storage::Dense { slots, .. } => slots.capacity(),
            _ => unreachable!(),
        };
        for id in (65..20001).step_by(2) {
            assert_eq!(slots.remove(id - 64), model.remove(&(id - 64)));
            slots.insert(id, id as u64);
            model.insert(id, id as u64);
            assert_matches(&mut slots, &model);
        }
        match &slots.storage {
            Storage::Dense { slots, .. } => assert_eq!(slots.capacity(), capacity),
            _ => panic!("ordinary windows must stay dense"),
        }
    }

    #[test]
    fn pinned_oldest_falls_back_without_lifetime_growth_or_losing_holes() {
        let mut slots = Streams::new();
        let mut model = BTreeMap::new();
        slots.insert(1, 100);
        model.insert(1, 100);
        for id in (3..100_001).step_by(2) {
            slots.insert(id, id as u64);
            model.insert(id, id as u64);
            assert_matches(&mut slots, &model);
            assert_eq!(slots.remove(id), model.remove(&id));
            assert_eq!(slots.remove(id), None);
            assert_eq!(slots.get_mut(id), None);
        }
        assert!(matches!(slots.storage, Storage::Sparse(_)));
        assert_eq!(slots.len(), 1);
        assert_eq!(slots.remove(1), Some(100));
        assert_eq!(slots.first(), None);
    }

    #[test]
    fn goaway_clears_exact_suffix_for_dense_and_sparse_ids() {
        for sparse in [false, true] {
            for last in [0, 1, 2, 3, 4, 5, 1000, 1001, u32::MAX] {
                let mut slots = Streams::new();
                let mut model = BTreeMap::new();
                for id in [1, 3, 5, if sparse { 1001 } else { 7 }] {
                    slots.insert(id, id as u64);
                    model.insert(id, id as u64);
                }
                slots.remove(3);
                model.remove(&3);
                let expected = model.len();
                model.retain(|&id, _| id <= last);
                assert_eq!(slots.remove_after(last), expected - model.len());
                assert_eq!(slots.remove_after(last), 0);
                assert_matches(&mut slots, &model);
                slots.clear();
                model.clear();
                assert_matches(&mut slots, &model);
                slots.insert(0x7fff_ffff, 99);
                assert_eq!(slots.get_mut(0x7fff_fffe), None);
                assert_eq!(slots.get_mut(1), None);
                assert_eq!(slots.remove(0x7fff_ffff), Some(99));
                assert_eq!(slots.first(), None);
            }
        }
    }

    #[test]
    fn mixed_lifecycles_match_ordered_map() {
        for seed in 1..=16u64 {
            let mut random = seed;
            let mut slots = Streams::new();
            let mut model = BTreeMap::new();
            let mut next = 1;
            for _ in 0..10000 {
                random ^= random << 13;
                random ^= random >> 7;
                random ^= random << 17;
                match random % 8 {
                    0..=3 if model.len() < 64 => {
                        slots.insert(next, random);
                        model.insert(next, random);
                        next += 2;
                    }
                    4 => {
                        let id = (random as u32 % next) | 1;
                        assert_eq!(slots.remove(id), model.remove(&id));
                    }
                    5 => {
                        if let Some((&id, _)) = model.first_key_value() {
                            assert_eq!(slots.remove(id), model.remove(&id));
                        }
                    }
                    6 => {
                        let last = random as u32 % next;
                        let before = model.len();
                        model.retain(|&id, _| id <= last);
                        assert_eq!(slots.remove_after(last), before - model.len());
                    }
                    _ => {
                        slots.clear();
                        model.clear();
                    }
                }
                assert_matches(&mut slots, &model);
            }
        }
    }
}
