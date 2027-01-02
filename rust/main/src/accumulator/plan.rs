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

impl Bounds {
    /// Walks the queue from its head and stops at the first bound.
    ///
    /// A batch never holds more than `max_size` items or more weight than the
    /// budget. The one exception is an item that is over the budget alone: it is
    /// taken only as the first item, and then nothing joins it.
    pub(super) fn plan(&self, weights: impl IntoIterator<Item = u32>) -> Planned {
        let mut planned = Planned {
            count: 0,
            weight: 0,
            full: None,
            exceeded: false,
        };
        for weight in weights {
            if planned.full.is_some() {
                planned.exceeded = true;
                break;
            }
            if let Some(bound) = self.weight {
                let sum = u64::from(planned.weight) + u64::from(weight);
                if planned.count > 0 && sum > u64::from(bound.max) {
                    planned.full = Some(BatchReason::Weight);
                    planned.exceeded = true;
                    break;
                }
                planned.weight = planned.weight.saturating_add(weight);
            }
            planned.count += 1;
            if self.max_size == Some(planned.count) {
                planned.full = Some(BatchReason::Size);
            } else if self.weight.is_some_and(|bound| planned.weight >= bound.max) {
                planned.full = Some(BatchReason::Weight);
            }
        }
        planned
    }

    /// The same plan for a queue of `len` items when only the size is bounded,
    /// without walking the queue.
    pub(super) fn plan_sized(&self, len: usize) -> Option<Planned> {
        let (None, Some(max)) = (self.weight, self.max_size) else {
            return None;
        };
        Some(Planned {
            count: len.min(max),
            weight: 0,
            full: (len >= max).then_some(BatchReason::Size),
            exceeded: len > max,
        })
    }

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
            assert_eq!(sized.plan_sized(len), Some(walked), "{len} items");
        }
        assert_eq!(both.plan_sized(3), None);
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
}
