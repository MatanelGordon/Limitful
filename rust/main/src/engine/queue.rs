//! The order in which queued jobs start, and in which callers get into the queue.

use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
};

/// After this many starts in a row that overtook the oldest job, it goes next.
const MAX_OVERTAKES: u64 = 8;

/// Queued jobs by priority, first in first out within one priority.
///
/// It stores sequence numbers only. A lower number was submitted earlier.
#[derive(Debug, Default, Clone)]
pub(super) struct Queue {
    by_rank: BTreeSet<(Reverse<i32>, u64)>,
    /// Each job's priority, and how many starts there had been when it came.
    by_age: BTreeMap<u64, (i32, u64)>,
    /// How many jobs have started from this queue.
    starts: u64,
    /// The value of `starts` when the oldest job of its moment last started.
    oldest_started_at: u64,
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
        self.by_age.insert(seq, (priority, self.starts));
    }

    /// The job that starts next.
    pub(super) fn head(&self) -> Option<u64> {
        let (oldest, overtakes) = self.oldest()?;
        if overtakes >= MAX_OVERTAKES {
            Some(oldest)
        } else {
            self.by_rank.first().map(|&(_, seq)| seq)
        }
    }

    /// Removes the head because it starts, which counts as overtaking the oldest job.
    pub(super) fn pop(&mut self) -> Option<u64> {
        let head = self.head()?;
        let was_oldest = self.oldest().is_some_and(|(oldest, _)| oldest == head);
        self.remove(head);
        self.starts += 1;
        if was_oldest {
            self.oldest_started_at = self.starts;
        }
        Some(head)
    }

    /// Removes a job that will not start. Returns whether it was queued.
    ///
    /// Nothing is counted again: the jobs behind it were overtaken by the same
    /// starts, so a caller that gives up does not make them wait longer.
    pub(super) fn remove(&mut self, seq: u64) -> bool {
        let Some((priority, _)) = self.by_age.remove(&seq) else {
            return false;
        };
        self.by_rank.remove(&(Reverse(priority), seq));
        true
    }

    /// Every queued job, oldest first.
    pub(super) fn iter(&self) -> impl Iterator<Item = u64> + '_ {
        self.by_age.keys().copied()
    }

    /// The oldest job, and how many starts in a row have overtaken it: those
    /// since it came, or since an oldest job last started, whichever is later.
    fn oldest(&self) -> Option<(u64, u64)> {
        let (&seq, &(_, came_at)) = self.by_age.first_key_value()?;
        Some((seq, self.starts - came_at.max(self.oldest_started_at)))
    }
}

/// Callers waiting outside a full queue, in the order they arrived.
///
/// A caller leaves from any place at the cost of a lookup, not of a walk
/// through the room: under overload thousands leave together.
#[derive(Debug, Clone)]
pub(super) struct Room<K = u64>(BTreeSet<K>);

impl<K> Default for Room<K> {
    fn default() -> Self {
        Self(BTreeSet::new())
    }
}

impl<K: Ord + Copy> Room<K> {
    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The caller that arrived first.
    pub(super) fn first(&self) -> Option<K> {
        self.0.first().copied()
    }

    /// Adds a caller. Numbers rise with the time of arrival.
    pub(super) fn push(&mut self, caller: K) {
        self.0.insert(caller);
    }

    /// Removes a caller. Returns whether it was waiting.
    pub(super) fn remove(&mut self, caller: K) -> bool {
        self.0.remove(&caller)
    }

    /// Every caller, the first to arrive first.
    pub(super) fn iter(&self) -> impl Iterator<Item = K> + '_ {
        self.0.iter().copied()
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

    // JO-011: a job that leaves does not make the ones behind it wait again.
    // The next oldest job was overtaken by the same eight starts
    #[test]
    fn removing_the_oldest_job_keeps_the_count() {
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
        assert_eq!(queue.head(), Some(2));
        assert_eq!(queue.pop(), Some(2));
        assert_eq!(queue.head(), Some(11), "and the count starts again");
    }

    // JO-011: only the starts since a job was queued count against it
    #[test]
    fn a_new_oldest_job_counts_from_its_own_arrival() {
        let mut queue = Queue::default();
        queue.push(1, 0);
        for seq in 2..=6 {
            queue.push(seq, 9);
        }
        for _ in 0..5 {
            queue.pop();
        }
        queue.push(7, 0); // queued after those five starts
        assert!(queue.remove(1));
        for seq in 8..=20 {
            queue.push(seq, 9);
        }
        let order = drain(&mut queue);
        assert_eq!(order.iter().position(|&seq| seq == 7), Some(8));
    }

    /// A caller's number that counts how often it is compared.
    #[derive(Clone, Copy)]
    struct Counted(u64);

    thread_local! {
        static COMPARISONS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }

    impl Counted {
        fn count() {
            COMPARISONS.with(|count| count.set(count.get() + 1));
        }
    }

    impl PartialEq for Counted {
        fn eq(&self, other: &Self) -> bool {
            Self::count();
            self.0 == other.0
        }
    }

    impl Eq for Counted {}

    impl PartialOrd for Counted {
        fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
            Some(self.cmp(other))
        }
    }

    impl Ord for Counted {
        fn cmp(&self, other: &Self) -> std::cmp::Ordering {
            Self::count();
            self.0.cmp(&other.0)
        }
    }

    // QA-020 at scale (D-166): a caller that leaves the waiting room costs the
    // logarithm of its size, not a walk through it, whatever the order
    #[test]
    fn leaving_the_waiting_room_does_not_walk_it() {
        const CALLERS: u64 = 4096;
        let mut room = Room::default();
        for caller in 0..CALLERS {
            room.push(Counted(caller));
        }
        COMPARISONS.with(|count| count.set(0));
        // 2053 has no factor in common with 4096, so this visits every caller
        // once, far from the front and from each other.
        for caller in (0..CALLERS).map(|n| n * 2053 % CALLERS) {
            assert!(room.remove(Counted(caller)));
        }
        assert!(room.is_empty());
        let each = COMPARISONS.with(std::cell::Cell::get) / CALLERS;
        assert!(
            each <= 64,
            "{each} comparisons for each of {CALLERS} callers"
        );
    }

    // QA-005: callers leave the waiting room in the order they arrived
    #[test]
    fn the_waiting_room_is_first_in_first_out() {
        let mut room = Room::default();
        for caller in [3_u64, 5, 8, 13] {
            room.push(caller);
        }
        assert!(room.remove(5) && !room.remove(5));
        assert_eq!((room.first(), room.len()), (Some(3), 3));
        assert_eq!(room.iter().collect::<Vec<_>>(), [3, 8, 13]);
        let taken = std::mem::take(&mut room);
        assert_eq!(taken.iter().collect::<Vec<_>>(), [3, 8, 13]);
        assert!(room.is_empty());
    }
}
