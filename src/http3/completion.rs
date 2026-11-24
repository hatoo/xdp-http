//! Retain ordinary completion batches without retaining exceptional event bursts.

type Finished = (u64, Option<u64>);

pub(super) struct Batch<'a> {
    events: &'a mut Vec<Finished>,
    retain_limit: usize,
}

impl<'a> Batch<'a> {
    pub(super) fn new(events: &'a mut Vec<Finished>, parallel: usize) -> Self {
        debug_assert!(events.is_empty());
        // Include the peer's configured uni-stream allowance and Vec's geometric
        // growth. This is a capacity bound, not an assumption that each request
        // produces exactly one event. Duplicate/late events may exceed it.
        let retain_limit = parallel
            .saturating_add(super::PEER_UNI_STREAMS)
            .checked_next_power_of_two()
            .unwrap_or(usize::MAX);
        Self {
            events,
            retain_limit,
        }
    }

    pub(super) fn push(&mut self, event: Finished) {
        self.events.push(event);
    }

    pub(super) fn drain(&mut self) -> std::vec::Drain<'_, Finished> {
        self.events.drain(..)
    }
}

impl Drop for Batch<'_> {
    fn drop(&mut self) {
        // Also run when parsing, critical-stream validation or sample recording
        // returns an error. A later poll must never replay an old completion.
        self.events.clear();
        if self.events.capacity() > self.retain_limit {
            *self.events = Vec::new();
        }
    }
}
