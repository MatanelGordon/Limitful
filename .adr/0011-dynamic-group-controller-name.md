# Name dynamic grouping DynamicGroupController

**Status:** accepted; controller/factory consequence superseded by ADR-0013

The public utility for groups discovered from runtime keys is named
`DynamicGroupController`. This supersedes ADR-0010: the name no longer implies
that every group must use concurrency-based `RateController` semantics.

## Constraints this creates

- Public documentation, filenames, binding symbols, and test families use
  `DynamicGroupController` and the `DGC` abbreviation.
- TypeScript exposes `DynamicGroupController` for one bound function and
  `DynamicGroupControllerFactory` for multiple wrapped functions.
- `DynamicGroupedRateController` is not retained as an alias because the library
  remains in its design stage.
