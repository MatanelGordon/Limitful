# Let per select each dynamic group's controller policy

**Status:** accepted

Each dynamic group is configured with a positive `limit` and a nullable `per`.
A defined duration creates a throughput-controlled group, while an omitted or
`null` value creates a concurrency-controlled rate group. This replaces the
arbitrary child-controller factory with one cohesive dynamic-group API.

## Constraints this creates

- `limit` maps to concurrency when `per` is absent or `null`, and to credits when
  `per` is a duration.
- A throughput group also supplies its caller-selected throughput strategy; no
  strategy default is introduced.
- Both variants accept all configuration shared by rate and throughput
  controllers: queue, overflow, timeouts, clock, scheduler, synchronization,
  priority scheduling, and adaptive capacity. Owner-level clock and scheduler
  values are defaults that a group may override for its child.
- Throughput-only options are available only on the throughput variant.
- TypeScript models the variants as a readonly union so invalid combinations are
  rejected at compile time.
