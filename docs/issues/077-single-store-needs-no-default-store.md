# Slice 077 — Don't require `default-store` when there is only one store

> Source: usage-simplification review (2026-12-12) · Type: AFK
> Status: done

Severity: **medium**. It is the only required setting, and usually there is nothing to choose.

## What to build

With one store bean and no `idempotency.default-store`, startup fails with "no store
configured". Use that store instead.

- `store` on the annotation wins, then `default-store`, then the only store there is.
- With several stores and neither set, startup still fails, and the message lists the
  qualifiers to choose from.
- `IdempotentAnnotationChecks.storeQualifier` and `PolicyResolver` resolve the store
  separately today. Do it in one place.

*Gives up:* adding a second store module to an application that relied on this makes startup
fail until `default-store` is set. That is safer than picking one.

## Acceptance criteria

- [x] With one store and no `default-store`, an `@Idempotent` endpoint and a listener are protected by it.
- [x] With two stores and no `default-store`, startup fails and the message names both.
- [x] `store` and `default-store` keep their precedence, and an unknown qualifier still fails startup.
- [x] README 3.2, 3.3 and 9 updated: no idempotency setting is required with one store.

## Blocked by

—

## Comments

**2026-12-12 (implemented):** `IdempotencyStoreQualifiers.resolve` is the only place that picks the store, for the startup checks and for the engine registry. `IdempotencyPolicy` no longer carries a `store`.
