# Slice 071 — Review against the design decisions: silent gaps and over-built parts

> Source: review of the library against CLAUDE.md "Design decisions" (2026-12-12) · Type: AFK
> Status: done

## What to build

**Gaps, where a representative use lost its protection or its message without a sign:**

1. A `@Transactional` listener committed its effect before the key was completed, on all
   three brokers: the advice ran inside the transaction, so a failed commit left the key
   completed and the redelivery was skipped. The advice now runs outside it (`@Order`).
2. A failed Kafka dead-letter send was ignored and the record acked. The publisher now
   waits for the broker and fails the delivery if the send fails.
3. `@Idempotent` on a method nothing intercepts (a service method, a `@KafkaHandler`, a
   method with two `@KafkaListener`s, a listener whose module is missing) started and ran
   unprotected. Startup now fails.
4. The metric `route` tag was the actual request path, one series per id. It is now the
   mapping's path pattern; the key is still scoped by the actual path.

**Simplifications, each with what it gives up:**

5. One buffering rule: every response is buffered in full. Removes
   `BoundedContentCachingResponseWrapper` and `IdempotencyStore.commitsEffect()`. *Gives
   up:* on Redis, a response over `max-body-size` is no longer streamed, so it costs
   memory; don't mark large downloads `@Idempotent`.
6. Postgres `reserve()` no longer loops when the record it lost to vanishes. *Gives up:* a
   duplicate arriving in the instant a record expires gets that record (a replay, or a
   `409`) instead of a fresh reservation, and one arriving as a record is purged gets a
   `409` to retry.
7. Postgres rolls back any reservation left on the thread, same key included. *Gives up:*
   reserving the same key twice on one thread, which only the contract suite did.
8. A `fieldPath` key is read only from the parsed JSON tree. *Gives up:* keys from bodies
   that aren't valid JSON (now treated as having no key), and the old text form of
   floating-point keys: `1.50` is now `1.50`, not `1.5`. A floating-point key reserved
   before the upgrade isn't recognized after it, until its TTL passes.

**Cleanup:** `idempotency.poll-jitter` (now a 50 ms constant) and
`idempotency.scope.principal-claim` (the `PrincipalClaimResolver` bean picks its own
claim) are gone. Spring Boot ignores an unknown property, so leaving them set has no
effect. Also gone: `EffectiveKeyFactory`, three `IdempotencyEngine` constructors and
`CachedBodyHttpServletRequest.MAX_BUFFERABLE_BYTES`. The web and messaging validators
share `IdempotentAnnotationChecks`.

**Source-incompatible for extensions:** `PrincipalClaimResolver.resolve` takes only the
`Principal`, `IdempotencyStore.await` has no jitter parameter, and a custom transport
adapter must register an `IdempotentMethodMatcher`.

## Acceptance criteria

- [x] On Kafka, RabbitMQ and JMS, a listener whose commit fails runs again on redelivery.
- [x] A failed dead-letter send fails the delivery.
- [x] A misplaced `@Idempotent` fails startup with a message naming the method.
- [x] Two paths of one mapping are recorded under one `route`, and their keys stay separate.
- [x] The full test suite passes.

## Blocked by

—
