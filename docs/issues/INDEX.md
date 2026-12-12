# Issues

## Batch 1 — in-memory store + header strategy

Tracer-bullet slices for the first batch from the PRD build order: `IdempotencyEngine`
+ in-memory fake `IdempotencyStore` + **header strategy**, proven end-to-end before
wiring the real Redis/Postgres bodies. Body-field strategy, Redis, and Postgres were
**out of scope** for this batch. All slices are **AFK**. All implemented.

| # | Slice | Blocked by |
|---|-------|-----------|
| [001](001-header-strategy-happy-path.md) | Header-strategy happy-path replay (foundation) | — |
| [002](002-payload-collision-422.md) | Payload collision → 422 | 001 |
| [003](003-concurrency-409-reject.md) | In-flight concurrency → 409 REJECT | 001 |
| [004](004-error-releases-key.md) | Error releases the key | 001 |
| [005](005-required-key-400.md) | Required key → 400 / `keyRequired` override | 001 |
| [006](006-policy-resolution-inheritance.md) | Policy resolution + global-default inheritance | 001 |
| [007](007-store-failure-posture.md) | Store-failure posture (fail-open / fail-closed) | 001, 006 |
| [008](008-expiration-new-key.md) | Expiration = new key | 001, 006 |
| [009](009-wait-mode-polling.md) | WAIT mode (core polling) + `response_unavailable` | 001, 003 |
| [010](010-startup-validation.md) | Startup validation (fail-fast) | 001 |
| [011](011-metrics.md) | Metrics | 001 |

## Batch 2 — body-field strategy

The second key resolution strategy (PRD build-order step 4). Most of the mechanics
(engine, policy, fingerprint/collision, `keyRequired`) already exist and are
strategy-agnostic — this batch is scoped to resolution + wiring, not re-plumbing.
Redis and Postgres remain out of scope. All slices are **AFK**.

| # | Slice | Blocked by |
|---|-------|-----------|
| [012](012-body-field-strategy-happy-path.md) | Body-field strategy: happy-path replay | 001 |
| [013](013-body-field-strategy-edge-cases.md) | Body-field strategy: missing/malformed field, non-scalar values, collision reuse | 012 |

## Batch 3 — Redis and Postgres stores

The two real `IdempotencyStore` implementations (currently scaffolds whose
methods all throw `UnsupportedOperationException`), plus the shared contract
test suite the PRD calls for. The Postgres batch had a HITL slice up front: the
current filter+interceptor architecture didn't yet make good on ADR 0001's
"reservation runs inside the effect's transaction" promise. Resolved by
[ADR 0003](../adr/0003-postgres-transaction-participation.md) — the store owns
its own transaction (opened in `reserve()`, closed in `complete()`/`release()`),
not the interceptor.

| # | Slice | Type | Blocked by |
|---|-------|------|-----------|
| [014](014-store-contract-test-suite.md) | `IdempotencyStore` contract test suite | AFK | — |
| [015](015-redis-store-end-to-end.md) | Redis store: end-to-end (happy path, outage, WAIT) | AFK | 014 |
| [016](016-postgres-transaction-participation-decision.md) | HITL: how does the Postgres reservation join the effect's own transaction? | HITL | — |
| [017](017-postgres-store-reserve-complete-release.md) | Postgres store: reserve/complete/release | AFK | 014 |
| [018](018-postgres-native-concurrency-and-cleanup.md) | Postgres store: native concurrency, safe self-promotion, expiration cleanup | AFK | 017 |
| [019](019-postgres-native-await.md) | `await()` as a real `IdempotencyStore` operation, with a native Postgres override | AFK | 009, 018 |

Not published to an issue tracker — none is configured in this workspace. To turn
these into tracked, agent-ready issues, set up the tracker and re-run the breakdown
against these files (apply the `ready-for-agent` triage label; `ready-for-human`
for the HITL slice).

## Batch 4 — bug hunt (2026-07-17)

Defects found by a code read of the shipped library; each filed with a
`@Disabled` repro test, unfixed by request (expose now, fix later). Removing a
test's `@Disabled` reproduces its failure. All slices are **AFK**.

| # | Slice | Type | Blocked by |
|---|-------|------|-----------|
| [028](028-fingerprint-float-precision-collision.md) | Fingerprint collapses distinct float payloads → missed collision (replays wrong response) | AFK | — |
| [029](029-store-reserve-conflict-vanished-record-500.md) | `reserve()` re-read race throws unmapped exception → raw 500, bypasses `onStoreFailure` | AFK | — |
| [030](030-wait-mode-interrupt-uncontrolled-500.md) | Interrupt during WAIT polling escapes as `IllegalStateException` → 500 | AFK | — |
| [031](031-default-await-clock-and-initial-check.md) | Default `await()` uses wall-clock (ignores injected `Clock`) and sleeps before first `find()` | AFK | — |
| [032](032-redis-slow-primary-loses-response.md) | Redis silently drops a slow primary's response once `lock-ttl` passes (documented best-effort limitation) | AFK | — |
| [033](033-postgres-dangling-reservation-scope.md) | Harden against a dangling Postgres reservation scope surviving thread reuse (defense-in-depth) | AFK | — |

## Batch 5 — messaging extension: core refactor + Kafka (2026-07-20)

Tracer-bullet slices from `docs/prd/messaging-extension.md`'s Phase 1/Phase 2
build order, sharpened via a `/grill-with-docs` session — see
[ADR 0004](../adr/0004-messaging-dedupe-only-v1-scope.md) (dedupe-only v1
scope) and [ADR 0005](../adr/0005-messaging-wait-disabled.md) (`WAIT`
disabled for messaging). RabbitMQ and JMS (PRD Phase 3) are **out of scope**
for this batch. All slices are **AFK**.

| # | Slice | Blocked by |
|---|-------|-----------|
| [034](034-messaging-core-route-handler-refactor.md) | Core refactor: route/handler generalization + messaging-ready primitives | — |
| [035](035-kafka-happy-path-dedupe-skip.md) | Kafka happy-path dedupe-skip (foundation) | 034 |
| [036](036-kafka-collision-dead-letter.md) | Kafka collision → dead-letter | 035 |
| [037](037-kafka-concurrent-duplicate-ack-skip.md) | Kafka concurrent in-progress duplicate → ack-and-skip | 035 |
| [038](038-kafka-store-failure-posture.md) | Kafka store-failure posture → nack-with-backoff / proceed unprotected | 035 |
| [039](039-kafka-missing-invalid-key-dead-letter.md) | Kafka missing/invalid key → dead-letter | 035 |
| [040](040-kafka-startup-validation-wait-disabled.md) | Kafka startup validation: reject `whenInProgress=WAIT` | 035 |
| [041](041-kafka-redis-store-end-to-end.md) | Redis store wired into the Kafka module end-to-end | 035 |
| [042](042-kafka-postgres-store-end-to-end.md) | Postgres store wired into the Kafka module end-to-end | 035, 034 |

## Batch 6 — messaging extension: RabbitMQ + messaging-core extraction (2026-07-22)

Tracer-bullet slices from `docs/prd/messaging-extension.md`'s Phase 3, first
half: RabbitMQ built the same way Kafka was (its own module, no shared
`-messaging-core` yet), then a wide-refactor extraction slice once both
brokers exist side by side and the broker-agnostic boundary can be drawn
from two real data points instead of guessed. JMS (the rest of Phase 3) is
**out of scope** for this batch — see Batch 7. All slices are **AFK**.

| # | Slice | Blocked by |
|---|-------|-----------|
| [043](043-rabbitmq-happy-path-dedupe-skip.md) | RabbitMQ happy-path dedupe-skip (foundation) | — |
| [044](044-rabbitmq-action-mapping-edge-cases.md) | RabbitMQ action-mapping edge cases (collision, concurrent-dup, store-failure, missing/invalid key) | 043 |
| [045](045-rabbitmq-startup-validation-wait-disabled.md) | RabbitMQ startup validation: reject `whenInProgress=WAIT` | 043 |
| [046](046-rabbitmq-redis-store-end-to-end.md) | Redis store wired into the RabbitMQ module end-to-end | 043 |
| [047](047-rabbitmq-postgres-store-end-to-end.md) | Postgres store wired into the RabbitMQ module end-to-end | 043 |
| [048](048-extract-messaging-core.md) | Extract `blocks-idempotency-messaging-core` (wide refactor) | 043, 044, 045, 046, 047 |

## Batch 7 — messaging extension: JMS (2026-07-22)

The second half of PRD Phase 3: JMS built directly against
`blocks-idempotency-messaging-core` (slice 048) rather than copying the
Kafka/RabbitMQ pattern a third time. All slices are **AFK**.

| # | Slice | Blocked by |
|---|-------|-----------|
| [049](049-jms-happy-path-dedupe-skip.md) | JMS happy-path dedupe-skip (foundation) | 048 |
| [050](050-jms-action-mapping-edge-cases.md) | JMS action-mapping edge cases (collision, concurrent-dup, store-failure, missing/invalid key) | 049 |
| [051](051-jms-startup-validation-wait-disabled.md) | JMS startup validation: reject `whenInProgress=WAIT` | 049 |
| [052](052-jms-redis-store-end-to-end.md) | Redis store wired into the JMS module end-to-end | 049 |
| [053](053-jms-postgres-store-end-to-end.md) | Postgres store wired into the JMS module end-to-end | 049 |

## Batch 8 — messaging extension: SQS (2026-07-30)

A fourth transport beyond `docs/prd/messaging-extension.md`'s original
JMS/RabbitMQ/Kafka scope — the PRD itself doesn't cover SQS, but the
broker-neutral skeleton it produced (`blocks-idempotency-messaging-core`,
slice 048) generalizes to it directly. Built on **Spring Cloud AWS 4.0.2**
(`@SqsListener`), not the raw AWS SDK v2 — the SDK has no annotated
listener method for the shared AOP advice to intercept, so it wouldn't fit
this library's architecture or drop cleanly into a Spring Cloud AWS
application. Sequenced the same way the JMS/RabbitMQ batches were:
foundation first, then action-mapping edge cases and store wiring as
follow-ons.

| # | Slice | Blocked by |
|---|-------|-----------|
| [054](054-sqs-happy-path-dedupe-skip.md) | SQS happy-path dedupe-skip (foundation) | 048 |
| [055](055-sqs-action-mapping-edge-cases.md) | SQS action-mapping edge cases (collision, concurrent-dup, store-failure, missing/invalid key) | 054 |
| [056](056-sqs-startup-validation-wait-disabled.md) | SQS startup validation: reject `whenInProgress=WAIT` | 054 |
| [057](057-sqs-redis-store-end-to-end.md) | Redis store wired into the SQS module end-to-end | 054 |
| [058](058-sqs-postgres-store-end-to-end.md) | Postgres store wired into the SQS module end-to-end | 054 |

## Batch 9 — system analysis (2026-11-19)

Defects and risks found by a whole-system code read (core, web, stores,
messaging). Filed **without** `@Disabled` repro tests, unlike Batch 4: writing
the repro is the first acceptance criterion where one applies. Item 064 is the
preventive companion to [033](033-postgres-dangling-reservation-scope.md). All
slices are **AFK** and `needs-triage`.

| # | Slice | Type | Blocked by |
|---|-------|------|-----------|
| [059](059-redis-messaging-redelivery-acked-while-locked.md) | Redis + messaging: primary's own redelivery ack-and-skipped while its stale lock lives → message lost | AFK | — |
| [060](060-fingerprint-ignores-query-string.md) | Fingerprint ignores the query string → different requests replay instead of 422 | AFK | — |
| [061](061-postgres-schema-column-limits-raw-500.md) | Postgres column limits narrower than accepted key/route/principal → raw 500 | AFK | — |
| [062](062-request-body-buffered-unbounded.md) | `@Idempotent` request bodies buffered fully into memory with no limit | AFK | — |
| [063](063-messaging-deserialized-payload-empty-body.md) | Kafka/JMS deserialized payload fingerprinted as empty body (dead-letters all / disables collisions) | AFK | — |
| [064](064-postgres-async-handler-startup-rejection.md) | Reject async `@Idempotent` handlers on the Postgres store at startup | AFK | — |
| [065](065-postgres-waiters-pool-exhaustion.md) | Postgres: blocked duplicate requests can exhaust the connection pool | AFK | — |
| [066](066-postgres-cleanup-unbatched-delete.md) | Postgres cleanup sweep is a single unbatched `DELETE` | AFK | — |
| [067](067-unauthenticated-shared-key-space-oracle.md) | Unauthenticated routes share one key space (existence oracle for body-field keys) | AFK | — |
| [068](068-messaging-duplicates-counted-as-response-unavailable.md) | Messaging duplicates are counted as `response_unavailable` (should be a distinct outcome) | AFK | — |

## Batch 10 — error-handler integration spike (2026-12-12)

Found by a spike combining this library with `blocks-error-handler`, then checked
against the code here. 069 implements
[ADR 0009](../adr/0009-commit-failures-go-through-exception-resolvers.md). Both are done.

| # | Slice | Type | Blocked by |
|---|-------|------|-----------|
| [069](069-commit-failure-bypasses-exception-handlers.md) | Postgres commit failure (incl. JPA flush) answers an empty 500 instead of the application's error | AFK | — |
| [070](070-replay-duplicates-current-response-headers.md) | Replay duplicates headers already on the response: breaks CORS, two `X-Trace-Id` | AFK | — |

## Batch 11 — review against the design decisions (2026-12-12)

| # | Slice | Type | Blocked by |
|---|-------|------|-----------|
| [071](071-design-decisions-review.md) | Review against the design decisions: silent gaps and over-built parts | AFK | — |

## Batch 12 — simplify usage (2026-12-12)

From a review of how the library is used. 072–074 lose data or protection without a clear
sign, so they come first. 075–079 change defaults or public API and are cheapest before the
first release.

| # | Slice | Type | Blocked by |
|---|-------|------|-----------|
| [072](072-kafka-outage-skips-messages.md) | Kafka: a short store outage or a stale lock skips messages with the default error handler | AFK | — |
| [073](073-redirects-release-the-key.md) | A `3xx` counts as a failure: on Postgres the handler's writes are rolled back | AFK | — |
| [074](074-configuration-mistakes-fail-at-startup.md) | Invalid `fieldPath`, `DEFAULT` as a global default, hyphenated JMS header and missing Postgres table should fail startup | AFK | — |
| [075](075-default-header-name.md) | Use one default header name everywhere: `Idempotency-Key` | AFK | — |
| [076](076-bare-idempotent-annotation.md) | A bare `@Idempotent` uses the default header | AFK | 075 |
| [077](077-single-store-needs-no-default-store.md) | Don't require `idempotency.default-store` when there is only one store | AFK | — |
| [078](078-bom-and-shorter-dependency-list.md) | BOM, and drop `core` from the dependencies a user has to add | AFK | — |
| [079](079-retry-after-too-long.md) | `Retry-After` is always `lock-ttl` (30 s), even when the key is already free | AFK | — |
| [080](080-document-typed-listener-payloads.md) | Document (and test) typed payloads in listeners | AFK | — |
| [081](081-remove-rarely-needed-settings.md) | Remove `poll-interval`, `replay.header-name` and `postgres.cleanup.batch-size` | AFK | — |
| [082](082-merge-startup-scans-and-metrics-methods.md) | Internals: one startup scan for listeners, one metrics method | AFK | 074 |
