# Changelog

## Unreleased

### Changed

- Run CI with this repository's own `scripts/check.sh` and standard tools
  pinned in `tools/go.mod`: `go vet`, race-enabled tests, glippy, govulncheck,
  gosec, gitleaks and apidiff. The repository no longer depends on
  go-library-tools; `.golib.yaml`, `modules.json`, `packages.json`, the
  Makefiles, the cspell setup, the API text baseline and the `.verification`
  evidence are removed.

## 2.1.1 - 2026-12-15

### Changed

- Give the terminal `Skipped` and `RolledBack` states explicit empty
  transition sets for the Golib lint floor. Allowed transitions are
  unchanged.
- Queue each observer's pending events in a bounded channel instead of a
  slice under a mutex. The bound of 16, drop-when-full, in-order delivery,
  panic isolation and the idle-exiting worker are unchanged.

### Documentation

- Clarify copied metadata versus borrowed callbacks, fenced ownership and
  transaction gaps, provider time/lease limits, asynchronous observer lifetime,
  adapter cleanup and replay obligations, forward-only migrations, and the
  single-segment administrative HTTP resource boundary.

## 2.1.0 - 2026-10-22

### Changed

- Publish the current source and documentation with a fresh immutable tag.
- Build with Go 1.27.3 to address GO-2026-6809 in `crypto/x509`.
  Consumers should use Go 1.27.3 or newer.

## 2.0.2 - 2026-10-07

### Maintenance

- Update the Docker API dependency used by PostgreSQL integration tests
  to v1.56.1 while preserving the v2 API and runtime dependency graph.

## 2.0.1 - 2026-10-05

### Changed

- Upgrade the PostgreSQL driver to PGX v5.11.0 while retaining the existing
  v2 API and transactional ledger contract.

### Compatibility

- Direct PGX users implementing `Rows` must provide its new `TypeMap` method.
  Review upstream connection-string parsing and text timestamp presentation
  changes when configuring pools. Sequencer preserves timestamp instants and
  does not promise fixed server offsets or locations.

### Maintenance

- Keep scripted PostgreSQL rows compatible with the driver and exercise live
  fenced renewal through unknown settlement without scheduler-dependent
  expiry assumptions.
- Adopt the immutable shared CI workflow v1.8.5 while retaining authenticated
  go-library-tools v1.7.2.
- Correct installation and consumer guidance for the already-published v2
  module.

## 2.0.0 - 2026-09-28

### Changed

- Publish these intentional stable-contract changes from the stable
  `github.com/faustbrian/go-sequencer/v2` module path. Version 1 remains on its
  released API and behavior.
- Raise the minimum supported and tested Go toolchain to 1.27.0
  ([70b160618d](https://github.com/faustbrian/go-sequencer/commit/70b160618de2bdad0ff51b3b0eea17db982cd524)).
- Require canonical lowercase `sha256:` definition checksums at plan, store,
  and queue boundaries. Convert legacy opaque checksums with `ChecksumBytes` on
  a new operation version, not an existing ledger identity; drain or reconcile
  old queued commands with compatible workers and retain old definitions for
  rollback until their claim window closes
  ([bd525432c8](https://github.com/faustbrian/go-sequencer/commit/bd525432c855d3d8b3892ae9cdcb663e9e3ad379)).
- Fail a fleet closed when an in-process handler remains active beyond its
  operation deadline, preserving the unknown outcome without admitting
  replacement work into the retained execution slot.
- Keep memory-store transitions monotonic across concurrent lease renewals
  without rejecting valid running or completion updates.
- Apply the same attempt deadline and retained-slot protection to approval,
  condition, transaction, and handler callbacks; contain approval panics and
  prevent late approvals from starting handlers.
- Isolate observer panics and blocking callbacks behind one bounded delivery
  worker per observer, with best-effort overflow behavior.
- Redact common credential forms and sensitive metadata keys at direct store
  boundaries, bound direct registration batches, and require pre-encoded
  bounded administrative inspection responses before committing HTTP headers.
- Adopt checksum-pinned go-library-tools v1.7.2 with the default secret-scanning
  rules and no repository-local allowlists.

### Maintenance

- Strengthen lease and durable-transition regression evidence
  ([113193eb4d](https://github.com/faustbrian/go-sequencer/commit/113193eb4d1c96e739e1866ef53f8bdc098d3c35),
  [3105e78692](https://github.com/faustbrian/go-sequencer/commit/3105e7869210717acddb094782297cce6c88d781)).
- Add exact PostgreSQL registration-limit regression coverage
  ([e6f98c01ad](https://github.com/faustbrian/go-sequencer/commit/e6f98c01addf289feb805d00ca16879064e3fa49)).
- Select risk-based release checks in the module manifest
  ([b58af2f14f](https://github.com/faustbrian/go-sequencer/commit/b58af2f14fdc0b082620dd768e9e0f332ec4dfee)).

## 1.1.1 - 2026-09-13

### Changed

- Refresh Docker API and Testcontainers dependencies, including the PostgreSQL
  adapter test dependency
  ([24b958d67a](https://github.com/faustbrian/go-sequencer/commit/24b958d67a69ffc8503dee893b001c62ee5f2aac),
  [9b4882d0d6](https://github.com/faustbrian/go-sequencer/commit/9b4882d0d6d977de551c2ad6990edb122244e7b2),
  [38f3625a75](https://github.com/faustbrian/go-sequencer/commit/38f3625a759c5dde912ca773295f71fe3535d38c)).

## 1.1.0 - 2026-09-09

### Added

- Add canonical `adapters/idempotency`, `adapters/lease`, `adapters/queue`,
  and `adapters/retry` package paths while retaining the released imports as
  compatibility facades.

### Changed

- Adopt the checksum-verified `go-library-tools` v1.6.2 contract and immutable
  reusable workflow.
- Replace universal coverage and mutation mandates with risk-classified,
  proportional assurance for repository changes and releases.

- Advance shared tooling and required CI enforcement to the immutable
  `go-library-tools` v1.4.0 release and its checksum-verified contract, and
  require online specification authority validation in local CI.
- Adopt schema-v2 cohesion metadata and a local cohesion gate for the public
  module, backed by the checksum-verified `go-library-tools` v1.3.0 release.
- Adopt the checksum-verified `go-library-tools` v1.3.0 repository contract,
  preserving package-owned verification policy, fixtures, API baselines, and
  mutation checkpoint imports while removing duplicated tooling.

### Documentation

- Add canonical installation, a standalone executable quick start, the public
  package map, Scheduler selection guidance, and explicit lifecycle, ownership,
  failure, and support navigation.
- Point ecosystem and package-family navigation at the immutable v1.4.0
  documentation release.
- Link the module to the immutable v1.3.0 Golib ecosystem and package-family
  guidance.

## 1.0.0 - 2026-08-25

### Fixed

- Resolve Kubernetes lifecycle evidence through the repository-owned gate
  digest helper instead of a removed monorepo-relative path.

### Changed

- Upgrade `moby/go-archive` and `golang.org/x/crypto` to their current
  security-fixed releases and reconcile the resulting indirect dependency
  graph.

- Exclude intentional nested modules from root local-proxy archives so local,
  bootstrap, CI, and public module checksums describe the same source
  boundary.

- Track the pinned documentation-tool lockfile so clean CI checkouts install
  the exact validated cspell dependency.

- Reconcile standalone dependency checksums against deterministic current
  module archives so CI, local verification, and release consumers resolve
  identical content.

- Harden standalone documentation validation with deterministic spelling and
  link checks, package-specific documentation gates, and repository-local
  contributor guidance.

### Documentation

- Link the package README to the repository documentation index.

### Changed

- Publish the module from its standalone `github.com/faustbrian/go-sequencer` identity while preserving its documented API and behavior.
- Upgrade `golang.org/x/text` to v0.41.0 so the dependency graph no longer
  contains GO-2026-5970.
- Fence forward resets while a compensation is claimed, running, replayable,
  deferred, or indeterminate. PostgreSQL deployments must apply the staged
  generation-fence migrations after resolving legacy in-flight compensation.
- Fail closed when cancellation races an unknown durable result, reject claims
  for a different local generation before handler execution, and add a
  PostgreSQL fence that prevents older binaries from replaying blocked unknown
  outcomes during rolling updates or rollback.
- Add executable scale-up, scale-down, suspended-container takeover, lifecycle
  race, stale-compensation, and shared retry/hedge-budget resilience proofs.
- Fail readiness immediately when lease ownership is lost even if a handler
  ignores cancellation, and recover expired leases in deterministic batches
  that bound PostgreSQL transactions and in-memory critical sections.
- Preserve ambiguous drain-only timeout outcomes as indeterminate, prevent
  recovered attempts from invoking handlers or reporting a running transition
  beyond `MaxAttempts`, require exact unrounded package coverage, and include
  real PostgreSQL restart, synchronous-standby promotion, reconnection, and
  benchmark evidence in resilience verification.
- Block expired claimed or running work as `indeterminate` by default;
  automatic replay now requires an explicit idempotent unknown-outcome policy,
  while manual reconciliation is attributed and bound to the exact attempt and
  fencing token.
- Persist terminal dead-letter state, allow attributed resume of canceled and
  dead-lettered operations, and model compensation as a separate operation
  tied to an exact dependency definition. Legacy `rolled_back` records remain
  readable but receive no new transitions.
- Clarify that the current API cannot make ledger claim or completion atomic
  with an application transaction, even when adapters use one database
  session; asynchronous execution remains cross-process and non-atomic.
- Persist exact dependency ID, version, and checksum references in PostgreSQL;
  deployment must apply the forward dependency expansion, resolve legacy rows
  from reviewed definitions, prove no unresolved rows remain, then enforce.
- Make embedded ledger migrations forward-only so a generic rollback cannot
  drop operation, attempt, and audit history.
- Persist channels, compensation links, unknown-outcome policy, and dead-letter
  policy in PostgreSQL; expired attempts now remain indeterminate unless the
  definition explicitly authorizes idempotent replay, with fenced attributable
  reconciliation for manual outcomes.
- Bound idempotency completion/failure and fenced-lease release calls with
  cancellation-detached cleanup deadlines. Existing constructors use a
  five-second default; callers may select a validated bound up to one minute.
  Unconfirmed cleanup is classified as an unknown result so replay cannot be
  authorized from an ordinary failure.
- Preserve queue delivery identity when publish admission is unknown, and add
  explicit acknowledgement, rejection, and unsettled worker dispositions.
- Add leaderless fleet lifecycle, readiness, fenced lease renewal, bounded
  drain, exact mixed-binary claim candidates, and explicit cooperative versus
  drain-only cancellation semantics.
- Require inline retry adapters to consume one shared execution budget, apply
  the lower independent attempt or exception bound, and keep durable and inline
  retry ownership explicit. Callers of `goretry.Adapter.Do` must now pass the
  `Attempt.Budget` supplied by an inline-mode handler.
- Document Kubernetes rollout, rollback, scale, suspension, termination,
  database failover, queue ambiguity, and unknown-result recovery semantics.
- Delegate local mutation checks to the canonical exact-100 repository runner
  instead of a reduced package-local efficacy threshold.
- Bound PostgreSQL dependency-definition JSON to 64 KiB on writes and reads,
  and fail closed when persisted compensation references exceed 4 KiB.
  Individual definition checksums are limited to 512 bytes, so newly encoded
  compensation references remain below the persisted-record bound.

### Fixed

- Convert platform-sized operation versions through checked signed parsing so
  PostgreSQL ledger writes cannot narrow an oversized value.
- Prevent a compensation accepted for one forward generation from crossing a
  reset or replay and acting on newer forward ownership, including during
  mixed-version PostgreSQL claim/reset races.
- Treat a transaction-manager error after a successful handler callback as an
  unknown commit result so automatic replay cannot duplicate a committed side
  effect whose acknowledgement was lost.
- Close claim admission atomically when lease ownership fails, and cancel a
  claim returned across that boundary without invoking its handler.
- Treat persisted skips as completed one-time outcomes on later synchronous
  runs instead of attempting an impossible second claim.
- Align the public transition model with audited claimed-attempt recovery and
  attributable successful-operation resets.
- Discard failed handler output so partial or secret-bearing data cannot enter
  durable attempt history.
- Treat cancellation racing registration or claim polling as graceful drain
  while preserving fail-closed behavior for durability failures.
- Preserve accepted owner and fencing details in completion and lease-recovery
  audit events, and reject memory-store ownership writes at lease expiry.
- Reject administrative inspect versions that exceed the platform `uint`
  range instead of narrowing them before controller dispatch.
- Fail closed when a synchronous runner cannot inspect the registered durable
  record instead of proceeding to claim with unknown ledger state.
- Bound reset and reconciliation actors and reasons, reject oversized
  authorized principals, and prevent memory resets from regressing ledger time.
- Bound detached fleet `MarkRunning` persistence by `ShutdownWait` so a stalled
  store cannot leak an accepted worker indefinitely.
- Bound fleet registration, recovery, claim, and renewal calls; a stalled
  store fails the fleet and cancels the accepted attempt before lease expiry.
- Reject malformed or oversized queued operation IDs, checksums, and delivery
  identities before dispatch or execution.
- Persist handler-reported unknown outcomes as `indeterminate` instead of a
  definite failure, and require explicit reconciliation or declared idempotency
  before replay.
- Treat recovered handler panics as indeterminate because the handler may have
  completed an external effect before panicking.
- Execute `Repeatable` synchronous successes through an attributed durable
  reset before the next claim instead of failing with no eligible operation.
- Apply the 64 KiB bound to the complete encoded output in every store so an
  otherwise individually bounded metadata map cannot fail only at PostgreSQL
  completion time.
- Persist independent replay-epoch attempt and typed retry-exception counters;
  reset starts a fresh budget while failover and unknown-result recovery retain
  the current budget instead of conflating it with lifetime attempt history.
- Enforce the transaction-manager exactly-once callback contract and classify
  repeated calls, swallowed callback errors, or post-callback panics as unknown
  instead of allowing duplicate execution or false success.
- Enforce direct store owner, completion-audit, dependency-count, and HTTP
  operation-resource bounds before durable or authorized work, and share the
  same operation-ID grammar across stores, queue, scheduler, and HTTP adapters.
- Bound plan checksums, descriptions, individual tags, and environment
  selectors, and apply the 512-byte checksum limit at direct store and claim
  boundaries before database access.
- Reject a handler's late success after its attempt context has already expired,
  so ignored cancellation cannot turn a declared timeout into durable success.
- Classify PostgreSQL registration commit errors as unknown durable outcomes,
  matching the other transactional ledger writes instead of implying that the
  registration definitely failed.
- Release every non-nil acquired fenced-lease handle, including handles whose
  ownership proof is malformed, so validation failure cannot leak the lease.

### Distribution

- Include the canonical MIT licence in the independently published module.

### Compatibility

- Added a pinned module export baseline so incompatible public API changes
  fail the canonical repository gate.

- Add immutable operation definitions and deterministic dependency plans.
- Add fenced synchronous execution, typed failure handling, audited resets,
  crash recovery, conditional skips, and manual approval.
- Add memory and PostgreSQL ledgers plus queue, scheduler, retry, lease,
  idempotency, migration, HTTP, and testing adapters.
- Add property, fuzz, race, integration, mutation, coverage, and benchmark
  gates.
