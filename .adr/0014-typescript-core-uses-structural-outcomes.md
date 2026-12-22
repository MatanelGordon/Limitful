# TypeScript core uses structural outcomes

**Status:** superseded by [ADR-0015](./0015-typescript-results-and-promises.md)

TypeScript core represents expected operational failures with an owned readonly
discriminated union, `Outcome<Value, Failure>`, returned through ordinary
promises. Core does not require neverthrow, Effect, or another result library.
Optional adapters may expose `Result` or `ResultAsync` without changing
scheduling behavior or the core contract.

## Why

Expected queue pressure, cancellation, deadlines, timeouts, and task failures
must remain typed values, but requiring a result library would make that library
part of every consumer's public type graph. The two-variant structural union is
enough for the controller boundary and remains interoperable with result
libraries for applications that want richer chaining.

## Constraints this creates

- Expected library and domain failures are readonly object-shaped unions.
- Configuration mistakes throw synchronously before a resource exists.
- Thrown or rejected user work is caught and normalized to a typed task-failure
  variant whose original value remains `unknown`.
- Core async operations return `Promise<Outcome<...>>`; optional adapters own any
  `ResultAsync` surface.
