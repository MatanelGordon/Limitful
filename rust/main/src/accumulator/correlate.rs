//! Matching the results a batch function returned to the inputs it was given.

use std::{
    collections::{HashMap, VecDeque},
    fmt,
    sync::Arc,
};

use crate::error::Refusal;

type InputKey<I> = Arc<dyn Fn(&I) -> String + Send + Sync>;
type OutputKey<T, E> = Arc<dyn Fn(&Result<T, E>) -> String + Send + Sync>;

/// How the results of a batch function are matched to its inputs.
///
/// The default is [`positional`](Self::positional). Pass another to
/// [`AccumulatorBuilder::correlation`](crate::AccumulatorBuilder::correlation)
/// when the service you call answers in its own order or leaves answers out.
pub struct Correlation<I, T, E>(Mode<I, T, E>);

enum Mode<I, T, E> {
    Positional,
    Lenient,
    Keyed {
        input: InputKey<I>,
        output: OutputKey<T, E>,
    },
}

/// What a batch produced for one input.
pub(super) enum Raw<T, E> {
    /// The batch function's result for this input.
    Completed(Result<T, E>),
    /// The batch function failed as a whole.
    Failed(Arc<E>),
    /// The results do not match the inputs, and this input has none.
    Violation(Arc<str>),
    /// The injected controller stopped the batch while it ran.
    Stopped(Refusal),
    /// A function of the caller panicked: which one, and its message.
    Panicked(Arc<str>),
}

impl<I, T, E> Correlation<I, T, E> {
    /// One result per input, in input order. Any other number of results fails
    /// the whole batch with [`Error::ContractViolation`](crate::Error::ContractViolation).
    #[must_use]
    pub fn positional() -> Self {
        Self(Mode::Positional)
    }

    /// Like [`positional`](Self::positional), but a short result fails only the
    /// inputs it has nothing for. More results than inputs still fail the batch.
    #[must_use]
    pub fn positional_lenient() -> Self {
        Self(Mode::Lenient)
    }

    /// Results may come back in any order. Each is matched to the input with the
    /// same key.
    ///
    /// Inputs with equal keys take the results with that key in the order they
    /// were returned. An input without a result, or a result without an input,
    /// fails the whole batch with
    /// [`Error::ContractViolation`](crate::Error::ContractViolation).
    ///
    /// Both functions run outside every lock, on the task that runs the batch.
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{AsyncAccumulator, Batch, Correlation};
    /// use std::time::Duration;
    ///
    /// type Row = (u32, String);
    ///
    /// /// Answers in its own order, like `SELECT .. WHERE id IN (..)`.
    /// async fn names(ids: Batch<u32>) -> Result<Vec<Result<Row, std::io::Error>>, std::io::Error> {
    ///     Ok(ids.iter().rev().map(|id| Ok((*id, format!("user {id}")))).collect())
    /// }
    ///
    /// # #[tokio::main(flavor = "current_thread", start_paused = true)]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let by_id = Correlation::keyed(
    ///     |id: &u32| id.to_string(),
    ///     |row: &Result<Row, std::io::Error>| match row {
    ///         Ok((id, _)) => id.to_string(),
    ///         Err(_) => String::new(), // matches no input, so the batch fails
    ///     },
    /// );
    /// let users = AsyncAccumulator::builder(names)
    ///     .max_batch_size(2)
    ///     .accumulation_interval(Duration::from_millis(10))
    ///     .correlation(by_id)
    ///     .build()?;
    ///
    /// let (first, second) = tokio::join!(users.submit(1), users.submit(2));
    /// assert_eq!(first?.1, "user 1");
    /// assert_eq!(second?.1, "user 2");
    /// # Ok(())
    /// # }
    /// ```
    pub fn keyed(
        input_key: impl Fn(&I) -> String + Send + Sync + 'static,
        output_key: impl Fn(&Result<T, E>) -> String + Send + Sync + 'static,
    ) -> Self {
        Self(Mode::Keyed {
            input: Arc::new(input_key),
            output: Arc::new(output_key),
        })
    }

    /// The key of each input, for a keyed correlation.
    pub(super) fn input_keys(&self, inputs: &[I]) -> Option<Vec<String>> {
        match &self.0 {
            Mode::Keyed { input, .. } => Some(inputs.iter().map(|each| input(each)).collect()),
            Mode::Positional | Mode::Lenient => None,
        }
    }

    /// One outcome per input, and whether the results kept the contract.
    pub(super) fn assign(
        &self,
        inputs: usize,
        keys: Option<Vec<String>>,
        results: Vec<Result<T, E>>,
    ) -> (Vec<Raw<T, E>>, bool) {
        let returned = results.len();
        let miscounted =
            || format!("the batch function returned {returned} results for {inputs} inputs");
        match (&self.0, keys) {
            (Mode::Keyed { output, .. }, Some(keys)) => by_key(&keys, results, output.as_ref()),
            (Mode::Lenient, _) if returned < inputs => {
                let reason: Arc<str> = format!("{}; this input has none", miscounted()).into();
                let missing = (returned..inputs).map(|_| Raw::Violation(Arc::clone(&reason)));
                let matched = results.into_iter().map(Raw::Completed);
                (matched.chain(missing).collect(), false)
            }
            _ if returned == inputs => (results.into_iter().map(Raw::Completed).collect(), true),
            _ => (violated(inputs, &miscounted()), false),
        }
    }
}

/// The same contract violation for every input.
fn violated<T, E>(inputs: usize, reason: &str) -> Vec<Raw<T, E>> {
    let reason: Arc<str> = reason.into();
    (0..inputs)
        .map(|_| Raw::Violation(Arc::clone(&reason)))
        .collect()
}

fn by_key<T, E>(
    keys: &[String],
    results: Vec<Result<T, E>>,
    output: &(dyn Fn(&Result<T, E>) -> String + Send + Sync),
) -> (Vec<Raw<T, E>>, bool) {
    let mut returned: HashMap<String, VecDeque<Result<T, E>>> = HashMap::new();
    for result in results {
        returned
            .entry(output(&result))
            .or_default()
            .push_back(result);
    }
    let mut matched = Vec::with_capacity(keys.len());
    for key in keys {
        let Some(result) = returned.get_mut(key).and_then(VecDeque::pop_front) else {
            let reason = format!("the batch function returned no result with the key {key:?}");
            return (violated(keys.len(), &reason), false);
        };
        matched.push(Raw::Completed(result));
    }
    let unmatched = returned.iter().find(|(_, left)| !left.is_empty());
    if let Some((key, _)) = unmatched {
        let reason = format!(
            "the batch function returned a result with the key {key:?}, which matches no input"
        );
        return (violated(keys.len(), &reason), false);
    }
    (matched, true)
}

impl<I, T, E> Default for Correlation<I, T, E> {
    fn default() -> Self {
        Self::positional()
    }
}

impl<I, T, E> Clone for Correlation<I, T, E> {
    fn clone(&self) -> Self {
        Self(match &self.0 {
            Mode::Positional => Mode::Positional,
            Mode::Lenient => Mode::Lenient,
            Mode::Keyed { input, output } => Mode::Keyed {
                input: Arc::clone(input),
                output: Arc::clone(output),
            },
        })
    }
}

impl<I, T, E> fmt::Debug for Correlation<I, T, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self.0 {
            Mode::Positional => "Correlation::positional()",
            Mode::Lenient => "Correlation::positional_lenient()",
            Mode::Keyed { .. } => "Correlation::keyed(..)",
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Plain = Correlation<u32, u32, ()>;

    fn values(assigned: &(Vec<Raw<u32, ()>>, bool)) -> Vec<Option<u32>> {
        let value = |raw: &Raw<u32, ()>| match raw {
            Raw::Completed(Ok(value)) => Some(*value),
            _ => None,
        };
        assigned.0.iter().map(value).collect()
    }

    // AA-008, AA-009, AA-023: the result count decides, by mode
    #[test]
    fn positional_modes_check_the_count() {
        let short = || vec![Ok(1), Ok(2)];
        let strict = Plain::positional().assign(3, None, short());
        assert_eq!((values(&strict), strict.1), (vec![None; 3], false));
        let lenient = Plain::positional_lenient().assign(3, None, short());
        assert_eq!(values(&lenient), [Some(1), Some(2), None]);
        assert!(!lenient.1);
        let surplus = Plain::positional_lenient().assign(1, None, short());
        assert_eq!((values(&surplus), surplus.1), (vec![None], false));
        let exact = Plain::positional().assign(2, None, short());
        assert_eq!((values(&exact), exact.1), (vec![Some(1), Some(2)], true));
    }

    // AA-011, AA-022: keys are matched one to one, whatever the order
    #[test]
    fn keyed_results_are_matched_one_to_one() {
        let keyed = Plain::keyed(u32::to_string, |result| {
            result
                .as_ref()
                .map_or_else(|()| "failed".to_owned(), u32::to_string)
        });
        let keys = |inputs: &[u32]| keyed.input_keys(inputs);
        let reordered = keyed.assign(3, keys(&[7, 8, 7]), vec![Ok(7), Ok(7), Ok(8)]);
        assert_eq!(values(&reordered), [Some(7), Some(8), Some(7)]);
        assert!(reordered.1);
        let missing = keyed.assign(2, keys(&[7, 8]), vec![Ok(7)]);
        assert_eq!((values(&missing), missing.1), (vec![None, None], false));
        let unknown = keyed.assign(1, keys(&[7]), vec![Ok(7), Err(())]);
        assert_eq!((values(&unknown), unknown.1), (vec![None], false));
    }
}
