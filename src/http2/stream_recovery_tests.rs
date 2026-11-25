use super::*;
use std::{cell::RefCell, rc::Rc};

struct Value {
    id: u32,
    drops: Rc<RefCell<BTreeMap<u32, usize>>>,
}

impl Drop for Value {
    fn drop(&mut self) {
        *self.drops.borrow_mut().entry(self.id).or_default() += 1;
    }
}

struct Model {
    streams: Streams<Value>,
    live: BTreeMap<u32, u32>,
    drops: Rc<RefCell<BTreeMap<u32, usize>>>,
    next: u32,
}

impl Model {
    fn new() -> Self {
        Self {
            streams: Streams::new(),
            live: BTreeMap::new(),
            drops: Rc::new(RefCell::new(BTreeMap::new())),
            next: 1,
        }
    }

    fn insert(&mut self) -> u32 {
        let id = self.next;
        self.next += 2;
        assert!(self.drops.borrow_mut().insert(id, 0).is_none());
        self.streams.insert(
            id,
            Value {
                id,
                drops: Rc::clone(&self.drops),
            },
        );
        self.live.insert(id, id);
        id
    }

    fn remove(&mut self, id: u32) {
        assert_eq!(self.streams.remove(id).map(|v| v.id), self.live.remove(&id));
        assert!(self.streams.remove(id).is_none());
        assert!(self.streams.get_mut(id).is_none());
    }

    fn check(&mut self) {
        assert_eq!(self.streams.len(), self.live.len());
        assert_eq!(
            self.streams.first().map(|(id, v)| (id, v.id)),
            self.live.first_key_value().map(|(&id, &value)| (id, value))
        );
        for (&id, &value) in &self.live {
            assert_eq!(self.streams.get_mut(id).map(|v| v.id), Some(value));
        }
        assert!(self.streams.get_mut(self.next).is_none());
        assert!(self.streams.get_mut(self.next - 1).is_none());
        for (&id, &count) in self.drops.borrow().iter() {
            assert_eq!(count, usize::from(!self.live.contains_key(&id)), "{id}");
        }
        match &self.streams.storage {
            Storage::Dense { slots, .. } => {
                assert!(slots.len() <= self.streams.high_water * 2);
                assert!(
                    slots.capacity() <= (self.streams.high_water * 2).next_power_of_two().max(4)
                );
                assert_eq!(slots.iter().flatten().count(), self.live.len());
                assert!(slots.is_empty() || slots.front().unwrap().is_some());
            }
            Storage::Sparse(tree) => assert_eq!(tree.len(), self.live.len()),
        }
    }

    fn sparse(&mut self, width: usize) -> u32 {
        assert!(self.live.is_empty());
        let oldest = self.insert();
        for _ in 0..5 {
            let ids: Vec<_> = (1..width).map(|_| self.insert()).collect();
            for id in ids.into_iter().rev() {
                self.remove(id);
            }
            self.check();
        }
        assert!(matches!(self.streams.storage, Storage::Sparse(_)));
        assert_eq!(self.live.len(), 1);
        oldest
    }

    fn assert_dense(&self) -> usize {
        match &self.streams.storage {
            Storage::Dense { slots, .. } => slots.capacity(),
            _ => panic!("a drained sparse window must recover dense storage"),
        }
    }
}

#[test]
fn drained_sparse_windows_recover_wrapped_and_reverse_completed_slots() {
    for width in [2, 3, 32, 127] {
        let mut model = Model::new();
        let oldest = model.sparse(width);
        model.remove(oldest);
        model.check();
        let high_water = model.streams.high_water;
        for _ in 0..width {
            model.insert();
        }
        let capacity = model.assert_dense();
        assert_eq!(model.streams.high_water, high_water);
        // Keep a full window rolling, wrapping its deque repeatedly.
        for _ in 0..width * 8 {
            let oldest = *model.live.first_key_value().unwrap().0;
            model.remove(oldest);
            model.insert();
            model.check();
            assert_eq!(model.assert_dense(), capacity);
        }
        // Reverse completion leaves holes until the oldest request retires.
        let ids: Vec<_> = model.live.keys().copied().rev().collect();
        for id in ids {
            model.remove(id);
            model.check();
        }
        for _ in 0..32 {
            for _ in 0..width {
                model.insert();
            }
            assert_eq!(model.assert_dense(), capacity);
            let ids: Vec<_> = model.live.keys().copied().collect();
            for id in ids {
                model.remove(id);
            }
            model.check();
        }
    }
}

#[test]
fn every_sparse_empty_transition_recovers_without_double_drops() {
    for mode in 0..4 {
        let mut model = Model::new();
        for _ in 0..24 {
            let oldest = model.sparse(8);
            for _ in 0..7 {
                model.insert();
            }
            match mode {
                0 => {
                    let ids: Vec<_> = model.live.keys().copied().collect();
                    for id in ids {
                        model.remove(id);
                    }
                }
                1 => {
                    let ids: Vec<_> = model.live.keys().copied().rev().collect();
                    for id in ids {
                        model.remove(id);
                    }
                }
                2 => {
                    model.streams.clear();
                    model.live.clear();
                    model.streams.clear();
                }
                _ => {
                    let len = model.live.len();
                    assert_eq!(model.streams.remove_after(oldest - 1), len);
                    assert_eq!(model.streams.remove_after(oldest - 1), 0);
                    model.live.clear();
                }
            }
            model.check();
            model.insert();
            model.assert_dense();
            model.check();
            model.streams.clear();
            model.live.clear();
            model.check();
        }
        let drops = Rc::clone(&model.drops);
        for _ in 0..8 {
            model.insert();
        }
        drop(model);
        assert!(drops.borrow().values().all(|&count| count == 1));
    }
}

#[test]
fn live_sparse_windows_stay_sparse_until_the_last_value_retires() {
    let mut model = Model::new();
    let oldest = model.sparse(32);
    let survivor = model.insert();
    for _ in 0..30 {
        model.insert();
    }
    model.remove(oldest);
    model.check();
    assert!(matches!(model.streams.storage, Storage::Sparse(_)));
    let before = model.live.len();
    model.live.retain(|&id, _| id <= survivor);
    assert_eq!(
        model.streams.remove_after(survivor),
        before - model.live.len()
    );
    // Even a small remaining span must not move or lose its live value.
    model.insert();
    assert!(matches!(model.streams.storage, Storage::Sparse(_)));
    model.check();
    let ids: Vec<_> = model.live.keys().copied().collect();
    for id in ids {
        model.remove(id);
    }
    model.insert();
    model.assert_dense();
    model.check();
}

#[test]
fn sparse_recovery_near_the_http2_id_limit_keeps_lookup_and_suffix_order() {
    for last in [
        0,
        0x7fff_fffa,
        0x7fff_fffb,
        0x7fff_fffc,
        0x7fff_fffd,
        0x7fff_fffe,
        0x7fff_ffff,
    ] {
        let mut model = Model::new();
        let oldest = model.sparse(8);
        model.remove(oldest);
        model.next = 0x7fff_fffb;
        for _ in 0..3 {
            model.insert();
        }
        model.assert_dense();
        model.remove(0x7fff_fffd);
        let before = model.live.len();
        model.live.retain(|&id, _| id <= last);
        assert_eq!(model.streams.remove_after(last), before - model.live.len());
        assert_eq!(model.streams.remove_after(last), 0);
        model.check();
        let ids: Vec<_> = model.live.keys().copied().collect();
        for id in ids {
            model.remove(id);
        }
        model.check();
    }
}
