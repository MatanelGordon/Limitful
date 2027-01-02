# Name dynamic keyed grouping DynamicGroupedRateController

**Status:** superseded by ADR-0011

The public utility for groups discovered from runtime keys is named
`DynamicGroupedRateController`, replacing `KeyedControllerRegistry`. The new
name presents it as the dynamic counterpart to `GroupedRateController`; the
per-key registry remains an internal lifecycle mechanism rather than the public
abstraction.

This is a naming decision only. Mandatory key bounds, idle eviction, one child
controller per live key, and compatibility with the shared controller contract
remain unchanged.

## Constraints this creates

- Public documentation, filenames, binding symbols, and test families use
  `DynamicGroupedRateController` and the `DGRC` abbreviation.
- TypeScript exposes `DynamicGroupedRateController` for one bound function and
  `DynamicGroupedRateControllerFactory` for multiple wrapped functions.
- The old public name is not retained as an alias because the library remains in
  its design stage and has no compatibility obligation yet.
