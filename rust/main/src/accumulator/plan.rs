//! Which queued items the next batch takes. Pure: it reads weights and decides.

use super::{BatchReason, OverMaxPolicy};

/// The bounds of one batch.
#[derive(Debug, Clone, Copy)]
pub(super) struct Bounds {
    pub(super) max_size: Option<usize>,
    pub(super) weight: Option<WeightBound>,
}

/// A weight budget and what happens to an item that is above it alone.
#[derive(Debug, Clone, Copy)]
pub(super) struct WeightBound {
    pub(super) max: u32,
    pub(super) over_max: OverMaxPolicy,
}

/// The items at the head of the queue that fit one batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Planned {
    /// How many items, counted from the head.
    pub(super) count: usize,
    /// Their summed weight. Meaningless without a weight bound.
    pub(super) weight: u32,
    /// The bound the batch reached, if it reached one.
    pub(super) full: Option<BatchReason>,
    /// Whether an item behind the batch was left out by a bound.
    pub(super) exceeded: bool,
}

/// The batch at the head of the queue, kept current as items come and go, so
/// that no decision has to walk the queue.
///
/// It always holds as many items as the bounds allow: either it is full, or it
/// holds the whole queue. A batch never holds more than `max_size` items or
/// more weight than the budget. The one exception is an item that is over the
/// budget alone: it is taken only as the first item, and then nothing joins it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Open {
    count: usize,
    weight: u32,
    /// The number of the last item in it.
    last: Option<u64>,
    full: Option<BatchReason>,
    exceeded: bool,
    /// How much of it was handed over before the latest flush: items and weight.
    flushed: (usize, u32),
}

impl Open {
    /// The whole batch.
    pub(super) fn planned(&self) -> Planned {
        Planned {
            count: self.count,
            weight: self.weight,
            full: self.full,
            exceeded: self.exceeded,
        }
    }

    /// The part of a batch that is not full which a flush takes: what was
    /// handed over before it, and no more.
    pub(super) fn flushed(&self) -> Planned {
        Planned {
            count: self.flushed.0,
            weight: self.flushed.1,
            full: None,
            exceeded: false,
        }
    }

    /// The number of the last item in the batch.
    pub(super) fn last(&self) -> Option<u64> {
        self.last
    }

    /// An item joined the end of the queue.
    pub(super) fn arrive(&mut self, bounds: &Bounds, seq: u64, weight: u32) {
        if self.full.is_some() {
            self.exceeded = true;
        } else {
            self.take(bounds, seq, weight);
        }
    }

    /// Adds the next item of the queue, unless it does not fit.
    fn take(&mut self, bounds: &Bounds, seq: u64, weight: u32) -> bool {
        if let Some(bound) = bounds.weight {
            let sum = u64::from(self.weight) + u64::from(weight);
            if self.count > 0 && sum > u64::from(bound.max) {
                self.full = Some(BatchReason::Weight);
                self.exceeded = true;
                return false;
            }
            self.weight = self.weight.saturating_add(weight);
        }
        self.count += 1;
        self.last = Some(seq);
        self.full = self.reached(bounds);
        true
    }

    /// The bound that what is in the batch reaches, if any.
    fn reached(&self, bounds: &Bounds) -> Option<BatchReason> {
        if bounds.max_size == Some(self.count) {
            Some(BatchReason::Size)
        } else if bounds
            .weight
            .is_some_and(|bound| self.count > 0 && self.weight >= bound.max)
        {
            Some(BatchReason::Weight)
        } else {
            None
        }
    }

    /// The item `seq` left the queue. Returns whether the batch has to be
    /// filled up again: with [`refill`](Self::refill), after
    /// [`ends_at`](Self::ends_at) if the item was the last one in it.
    pub(super) fn depart(&mut self, bounds: &Bounds, seq: u64, weight: u32, flushed: bool) -> bool {
        match self.last {
            Some(last) if seq <= last => {
                self.count = self.count.saturating_sub(1);
                if bounds.weight.is_some() {
                    self.weight = self.weight.saturating_sub(weight);
                }
                if flushed {
                    self.flushed.0 = self.flushed.0.saturating_sub(1);
                    if bounds.weight.is_some() {
                        self.flushed.1 = self.flushed.1.saturating_sub(weight);
                    }
                }
                true
            }
            // It may be the item that did not fit.
            _ => self.exceeded,
        }
    }

    /// Corrects the number of the last item in the batch.
    pub(super) fn ends_at(&mut self, last: Option<u64>) {
        self.last = last;
    }

    /// Fills the batch up from `rest`, the queued items behind it in order.
    /// Items up to `flush_upto` were handed over before the latest flush.
    pub(super) fn refill(
        &mut self,
        bounds: &Bounds,
        rest: impl IntoIterator<Item = (u64, u32)>,
        flush_upto: Option<u64>,
    ) {
        self.full = self.reached(bounds);
        self.exceeded = false;
        for (seq, weight) in rest {
            if self.full.is_some() {
                self.exceeded = true;
                break;
            }
            if !self.take(bounds, seq, weight) {
                break;
            }
            if flush_upto.is_some_and(|upto| seq <= upto) {
                self.flushed = (self.count, self.weight);
            }
        }
    }

    /// A flush was requested: everything in the batch was handed over before it.
    pub(super) fn seal(&mut self) {
        self.flushed = (self.count, self.weight);
    }
}

impl Bounds {
    /// Why an item of this weight can never be batched, if it cannot.
    pub(super) fn refuses(&self, weight: u32) -> Option<String> {
        let bound = self.weight?;
        if weight == 0 {
            return Some(
                "the weight function returned zero; every item must weigh at least 1".to_owned(),
            );
        }
        (weight > bound.max && bound.over_max == OverMaxPolicy::Reject).then(|| {
            format!(
                "the item weighs {weight}, above `max_batch_weight` {}; split it, or use `OverMaxPolicy::RunAlone`",
                bound.max
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    impl Bounds {
        /// The batch at the head of a queue with these weights, by walking it.
        /// [`Open`] has to agree with it after every change.
        fn plan(&self, weights: impl IntoIterator<Item = u32>) -> Planned {
            let mut open = Open::default();
            let rest = (0_u64..).zip(weights);
            open.refill(self, rest, None);
            open.planned()
        }
    }

    fn weighted(max: u32, max_size: Option<usize>) -> Bounds {
        Bounds {
            max_size,
            weight: Some(WeightBound {
                max,
                over_max: OverMaxPolicy::RunAlone,
            }),
        }
    }

    fn planned(count: usize, weight: u32, full: Option<BatchReason>, exceeded: bool) -> Planned {
        Planned {
            count,
            weight,
            full,
            exceeded,
        }
    }

    // WAA-003, WAA-004: the item that would overshoot is left for the next batch
    #[test]
    fn an_item_that_does_not_fit_is_left_out() {
        let bounds = weighted(10, None);
        let weight = Some(BatchReason::Weight);
        assert_eq!(bounds.plan([4, 4, 4, 6, 2]), planned(2, 8, weight, true));
        assert_eq!(bounds.plan([4, 6, 2]), planned(2, 10, weight, true));
        assert_eq!(bounds.plan([4, 6]), planned(2, 10, weight, false));
        assert_eq!(bounds.plan([2]), planned(1, 2, None, false));
        assert_eq!(bounds.plan([]), planned(0, 0, None, false));
    }

    // WAA-006, WAA-007: an over-max item is taken only alone
    #[test]
    fn an_over_max_item_is_alone() {
        let bounds = weighted(10, None);
        let weight = Some(BatchReason::Weight);
        assert_eq!(bounds.plan([12, 1]), planned(1, 12, weight, true));
        assert_eq!(bounds.plan([1, 12]), planned(1, 1, weight, true));
        assert_eq!(bounds.plan([u32::MAX]), planned(1, u32::MAX, weight, false));
        assert_eq!(bounds.plan([1, u32::MAX]), planned(1, 1, weight, true));
    }

    // AA-017: the size bound holds, alone and next to a weight bound
    #[test]
    fn the_size_bound_holds() {
        let size = Some(BatchReason::Size);
        let both = weighted(10, Some(2));
        assert_eq!(both.plan([1, 1, 1]), planned(2, 2, size, true));
        assert_eq!(both.plan([1, 9]), planned(2, 10, size, false));
        assert_eq!(
            both.plan([9, 9]),
            planned(1, 9, Some(BatchReason::Weight), true)
        );
        let sized = Bounds {
            max_size: Some(3),
            weight: None,
        };
        for len in 0..6 {
            let walked = sized.plan(std::iter::repeat_n(1, len));
            let full = (len >= 3).then_some(BatchReason::Size);
            assert_eq!(walked, planned(len.min(3), 0, full, len > 3), "{len} items");
        }
    }

    // WAA-005: only `Reject` refuses an over-max item; zero is refused under both policies
    #[test]
    fn refusals_follow_the_policy() {
        let run_alone = weighted(10, None);
        assert_eq!(run_alone.refuses(11), None);
        assert!(run_alone.refuses(0).is_some());
        let mut reject = run_alone;
        reject.weight = Some(WeightBound {
            max: 10,
            over_max: OverMaxPolicy::Reject,
        });
        assert_eq!(reject.refuses(10), None);
        assert!(reject.refuses(11).is_some_and(|why| why.contains("11")));
        let unweighted = Bounds {
            max_size: Some(1),
            weight: None,
        };
        assert_eq!(unweighted.refuses(0), None);
    }

    /// A queue that keeps its open batch the way the accumulator does.
    struct Model {
        bounds: Bounds,
        queue: BTreeMap<u64, u32>,
        open: Open,
        flush_upto: Option<u64>,
        next: u64,
    }

    impl Model {
        fn new(bounds: Bounds) -> Self {
            Self {
                bounds,
                queue: BTreeMap::new(),
                open: Open::default(),
                flush_upto: None,
                next: 0,
            }
        }

        fn push(&mut self, weight: u32) {
            self.next += 1;
            self.queue.insert(self.next, weight);
            self.open.arrive(&self.bounds, self.next, weight);
        }

        fn remove(&mut self, seq: u64) {
            let Some(weight) = self.queue.remove(&seq) else {
                return;
            };
            let flushed = self.flush_upto.is_some_and(|upto| seq <= upto);
            if self.open.depart(&self.bounds, seq, weight, flushed) {
                if self.open.last() == Some(seq) {
                    let before = self.queue.range(..seq).next_back();
                    self.open.ends_at(before.map(|(seq, _)| *seq));
                }
                self.refill();
            }
        }

        fn refill(&mut self) {
            let from = self.open.last().map_or(0, |last| last + 1);
            let rest = self
                .queue
                .range(from..)
                .map(|(seq, weight)| (*seq, *weight));
            self.open.refill(&self.bounds, rest, self.flush_upto);
        }

        /// Takes the open batch out of the queue, as forming a batch does.
        fn form(&mut self) {
            for _ in 0..self.open.planned().count {
                self.queue.pop_first();
            }
            self.open = Open::default();
            self.refill();
        }

        fn flush(&mut self) {
            self.flush_upto = self.queue.keys().next_back().copied();
            self.open.seal();
        }

        fn check(&self, step: usize) {
            let walked = self.bounds.plan(self.queue.values().copied());
            assert_eq!(self.open.planned(), walked, "step {step}: {:?}", self.queue);
            let upto = self.flush_upto.unwrap_or(0);
            let before = self.queue.range(..=upto).take(walked.count);
            let (count, weight) = before.fold((0, 0_u32), |(count, weight), (_, each)| {
                (count + 1, weight.saturating_add(*each))
            });
            let weight = if self.bounds.weight.is_some() {
                weight
            } else {
                0
            };
            if count > 0 {
                let flushed = self.open.flushed();
                assert_eq!(
                    (flushed.count, flushed.weight),
                    (count, weight),
                    "step {step}"
                );
            }
        }
    }

    // R08-9, WAA-003, WAA-009: the batch kept while items come and go is the batch a walk of the queue finds
    #[test]
    fn the_kept_batch_is_the_walked_batch() {
        let all_bounds = [
            weighted(10, None),
            weighted(10, Some(3)),
            weighted(1, None),
            Bounds {
                max_size: Some(4),
                weight: None,
            },
        ];
        for (which, bounds) in all_bounds.into_iter().enumerate() {
            let mut model = Model::new(bounds);
            // A small generator of its own: the same steps on every run.
            let mut seed = 0x9E37_79B9_u64 + which as u64;
            let mut random = move |below: u64| {
                seed = seed
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                (seed >> 33) % below
            };
            for step in 0..4000 {
                match random(10) {
                    0..=4 => {
                        let heavy = random(12) == 0;
                        let weight = if heavy { 15 } else { 1 + random(6) };
                        model.push(u32::try_from(weight).unwrap_or(1));
                    }
                    5..=7 => {
                        let span = model.next.max(1);
                        let first = model.queue.keys().next().copied().unwrap_or(0);
                        model.remove(first + random(span.min(8)));
                    }
                    8 => model.form(),
                    _ => model.flush(),
                }
                model.check(step);
            }
        }
    }
}
