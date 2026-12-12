# Slice 081 — Remove three settings nobody needs to tune

> Source: usage-simplification review (2026-12-12) · Type: AFK
> Status: done

Severity: **low**. Easier to add a setting later than to remove one after a release.

## What to build

Remove these and keep their current defaults as constants:

| Setting | Value kept | What it gives up |
|---|---|---|
| `idempotency.poll-interval` | 100 ms | Polling less often under many `WAIT` duplicates on Redis |
| `idempotency.replay.header-name` | `Idempotency-Replayed` | Renaming the header; the reject header can't be renamed either |
| `idempotency.postgres.cleanup.batch-size` | 1000 | Tuning the size of each `DELETE` |

`IdempotencyStore.await` loses its `pollInterval` parameter, and `IdempotencyEngine`,
`IdempotencyEngineRegistry` and `PostgresIdempotencyCleanupJob` lose a constructor parameter.
Tests that need a shorter interval or batch can use a package-private constructor.

Spring Boot ignores unknown properties, so an application that still sets one isn't told.

## Acceptance criteria

- [x] The three settings are gone from the code, README 6.4, 9 and 11.6, and the PRD's settings list.
- [x] `WAIT` polling, the replay header and the cleanup job behave as they do today with the defaults.
- [x] The full test suite passes.

## Blocked by

—

## Comments

**2026-12-12 (implemented):** The values are constants now: 100 ms, `Idempotency-Replayed` and 1000 rows.
