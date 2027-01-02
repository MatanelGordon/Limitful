# One package or three?

The owner named the two additions `limitful/react` and `limitful/node`. There
are two ways to ship that. This page compares them and recommends one. It
covers both additions, because the answer should be the same for both.

## The two options

**A. Subpaths of `limitful`.** One package. React and Node code are extra
entry points in it.

<!-- dx: skip -->
```ts
import { createRateController } from "limitful";
import { useSnapshot } from "limitful/react";
import { closeOnSignals } from "limitful/node";
```

```json
{
  "name": "limitful",
  "exports": {
    ".": "./dist/index.js",
    "./react": "./dist/react.js",
    "./node": "./dist/node.js"
  },
  "peerDependencies": { "react": "^18.0.0 || ^19.0.0" },
  "peerDependenciesMeta": { "react": { "optional": true } }
}
```

**B. Separate packages.** Three packages. The additions name `limitful` as a
peer dependency.

<!-- dx: skip -->
```ts
import { createRateController } from "limitful";
import { useSnapshot } from "@limitful/react";
import { closeOnSignals } from "@limitful/node";
```

```json
{
  "name": "@limitful/react",
  "exports": { ".": "./dist/index.js" },
  "peerDependencies": {
    "limitful": "0.x",
    "react": "^18.0.0 || ^19.0.0"
  }
}
```

For the developer the difference is one character in an import, and one more
name in `npm install`.

## Comparison

| Question | A. Subpaths | B. Separate packages |
| --- | --- | --- |
| Install | One package | Two: `npm install limitful @limitful/react` |
| Does React appear in the core's manifest? | Yes, as an optional peer. A Node service with no React sees it in `npm ls`, in dependency reports and in update tools. | No |
| Can the core's React range disturb an install? | Yes. A workspace that has React 17 for another app gets a peer warning from `limitful`, or a failed install where peer checks are strict, though it never imports `limitful/react`. | No. Only who installs `@limitful/react` meets its React range. |
| "No runtime dependencies, no Node built-ins" | True for the main entry only. The package then contains files that import `node:` modules and `react`. | True for the whole package. It cannot import what is not there. |
| [D-267](https://github.com/MatanelGordon/Limitful/blob/feat/typescript-v1/docs/decisions.md#d-267-a-drain-waits-for-running-work-and-the-application-handles-process-signals): "Core never imports it, so browser users carry none of it" | Holds by discipline: a test must prove that no file of the main entry imports a file of `./node` | Holds by construction |
| Versions | One number. A fix in a hook releases the core. Dropping React 18 later is a major version of `limitful` for everybody. | Each package has its own. The peer range says which core versions fit. |
| Two copies of the core | Cannot happen | Unlikely with a peer dependency: the application's copy is used, unless the versions do not fit. It would happen with a normal dependency, and `instanceof LimitfulException` would then fail. |
| Tests in the core's pipeline | The core's CI needs React, a DOM and several React versions | Each package tests itself |
| Same pattern as the other additions | No. `@limitful/redis` and `@limitful/neverthrow` are separate packages, and D-267 names `@limitful/node`. | Yes |
| Finding it | One README | A table in the core's README, as the guide already has |

### What other libraries do

| Library | Shape | Note |
| --- | --- | --- |
| [Zustand](https://github.com/pmndrs/zustand), [Jotai](https://github.com/pmndrs/jotai), [Valtio](https://github.com/pmndrs/valtio) | A: one package, `react` as an optional peer, a `/vanilla` entry | React is the main use. The part without React is the side entry. |
| [SWR](https://swr.vercel.app/) | One package, React only | |
| [TanStack Query](https://tanstack.com/query/latest) | B: `@tanstack/query-core` and `@tanstack/react-query` | One adapter package per framework |
| [TanStack Pacer](https://tanstack.com/pacer/latest/docs/overview) | B: `@tanstack/pacer` and `@tanstack/react-pacer` | The nearest neighbour: queues and rate limits, with hooks |
| [Redux](https://redux.js.org/) and [React Redux](https://react-redux.js.org/) | B | |
| [XState](https://stately.ai/docs/xstate) and `@xstate/react` | B | |
| [Nano Stores](https://github.com/nanostores/nanostores) and `@nanostores/react` | B | |

The libraries with shape A are React libraries with a way out of React.
Limitful is the other way round: a library for any runtime, with React as one
place it is used. Libraries of that kind use shape B.

## A third question: should `@limitful/react` export the core too?

TanStack's React packages export their whole core again, so a React user
installs and imports one package. For Limitful this has a real cost.

The entry file of `@limitful/react` starts with `"use client"`, because it
contains hooks. A Server Component that imported `createRateController` from it
would get a client reference and not the function. The same file could not
serve both sides.

Controllers are also created in files that have nothing to do with React, such
as `api.ts`. Importing them from a package named "react" says the wrong thing.

So: no. `@limitful/react` exports its hooks and nothing else.

## Recommendation

**B, separate packages: `@limitful/react` and `@limitful/node`, each with
`limitful` as a peer dependency, and no export of the core from either.**

The deciding reasons, in order:

1. The core promises that it has no dependencies and no Node built-ins, and
   D-267 promises that browser users carry no signal handling. Separate
   packages keep those promises by construction. Subpaths keep them only as
   long as a test is watching.
2. React in the core's manifest costs every user who does not use React, and
   can disturb an install.
3. It is the pattern the project already has for Redis and neverthrow, and the
   one D-267 names for Node. `@limitful/node` is already built this way on the
   branch `ts/node`, with `limitful` as a peer dependency.

What B costs: a second install line, and a peer range to maintain. Both
packages use only the public surface of the core (`snapshot`, `subscribe`,
`close`, and the functions `wrap` returns), so the range can stay wide.

A would be the better choice only if the additions were a few lines each and
had no dependency of their own. The Node one is close to that. The React one
is not, because of `react` itself.
