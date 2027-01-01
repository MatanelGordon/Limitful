//! The order in which queued jobs start.

use std::{cmp::Reverse, collections::BTreeMap, collections::BTreeSet};

/// After this many starts in a row that overtook the oldest job, it goes next.
const MAX_OVERTAKES: u8 = 8;

/// Queued jobs by priority, first in first out within one priority.
///
/// It stores sequence numbers only. A lower number was submitted earlier.
#[derive(Debug, Default, Clone)]
pub(super) struct Queue {
    by_rank: BTreeSet<(Reverse<i32>, u64)>,
    by_age: BTreeMap<u64, i32>,
    overtakes: u8,
}

impl Queue {
    pub(super) fn len(&self) -> usize {
        self.by_age.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.by_age.is_empty()
    }

    pub(super) fn push(&mut self, seq: u64, priority: i32) {
        self.by_rank.insert((Reverse(priority), seq));
        self.by_age.insert(seq, priority);
    }

    /// The job that starts next.
    pub(super) fn head(&self) -> Option<u64> {
        if self.overtakes >= MAX_OVERTAKES {
            self.oldest()
        } else {
            self.by_rank.first().map(|&(_, seq)| seq)
        }
    }

    /// Removes the head because it starts, which counts as overtaking the oldest job.
    pub(super) fn pop(&mut self) -> Option<u64> {
        let head = self.head()?;
        let overtakes = self.overtakes;
        let was_oldest = self.oldest() == Some(head);
        self.remove(head);
        self.overtakes = if was_oldest { 0 } else { overtakes + 1 };
        Some(head)
    }

    /// Removes a job that will not start. Returns whether it was queued.
    pub(super) fn remove(&mut self, seq: u64) -> bool {
        let was_oldest = self.oldest() == Some(seq);
        let Some(priority) = self.by_age.remove(&seq) else {
            return false;
        };
        self.by_rank.remove(&(Reverse(priority), seq));
        if was_oldest {
            self.overtakes = 0;
        }
        true
    }

    /// Every queued job, oldest first.
    pub(super) fn iter(&self) -> impl Iterator<Item = u64> + '_ {
        self.by_age.keys().copied()
    }

    fn oldest(&self) -> Option<u64> {
        self.by_age.first_key_value().map(|(&seq, _)| seq)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn drain(queue: &mut Queue) -> Vec<u64> {
        std::iter::from_fn(|| queue.pop()).collect()
    }

    // JO-010: equal priorities start in submission order
    #[test]
    fn equal_priorities_are_first_in_first_out() {
        let mut queue = Queue::default();
        for seq in [1, 2, 3] {
            queue.push(seq, 0);
        }
        assert_eq!(drain(&mut queue), [1, 2, 3]);
    }

    // JO-009: a higher number starts first
    #[test]
    fn a_higher_priority_starts_first() {
        let mut queue = Queue::default();
        queue.push(1, 0);
        queue.push(2, 5);
        queue.push(3, -5);
        queue.push(4, 5);
        assert_eq!(drain(&mut queue), [2, 4, 1, 3]);
    }

    // JO-011: a steady high-priority stream does not starve older work
    #[test]
    fn the_oldest_job_starts_after_eight_overtakes() {
        let mut queue = Queue::default();
        queue.push(1, 0);
        for seq in 2..=20 {
            queue.push(seq, 9);
        }
        let order = drain(&mut queue);
        assert_eq!(order.iter().position(|&seq| seq == 1), Some(8));
    }

    #[test]
    fn removing_the_oldest_job_resets_the_count() {
        let mut queue = Queue::default();
        queue.push(1, 0);
        queue.push(2, 0);
        for seq in 3..=30 {
            queue.push(seq, 9);
        }
        for _ in 0..8 {
            queue.pop();
        }
        assert!(queue.remove(1));
        assert!(!queue.remove(1));
        assert_eq!(queue.head(), Some(11));
    }
}
