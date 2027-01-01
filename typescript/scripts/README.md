# Workspace scripts and package checks

## `smoke.mjs` (`npm run smoke`)

Packs every non-private workspace package, installs the tarballs into a fresh
project outside the workspace, then typechecks and runs:

- one import-only file per package;
- every `` ```ts `` block in the package `README.md` that has a line
  `<!-- smoke -->` directly above it. Each block is its own module, so it must
  carry its own imports and finish on its own (Node types are not available).

## `check:package`

`publint --strict` and `attw --pack . --profile esm-only`. The packages are
ESM-only on purpose, so the profile ignores the CommonJS resolution modes
(`node10` and `require` from CJS) that would otherwise be reported as failures.
