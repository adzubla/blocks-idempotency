# Slice 079 — `Retry-After` tells clients to wait 30 s for a request that takes one

> Source: usage-simplification review (2026-12-12) · Type: AFK
> Status: done

Severity: **medium**. It delays every client that follows the README's retry loop.

## What to build

`IdempotencyEngine` passes `lockTtl` as the retry delay of every retryable `409`. Probe against
`4517294`:

- A duplicate of a handler that takes 1 s gets `Retry-After: 30`.
- A `WAIT` duplicate whose first request failed gets reason `released` and
  `Retry-After: 30`, although the key is already free.

Answer a constant `Retry-After: 1` for `in_progress`, `released` and `timeout`.
`response_unavailable` still has none. `EngineDecision.Reject` and
`IdempotencyConflictException` no longer need to carry a duration.

*Gives up:* after a crash on Redis, a client polls every second until `lock-ttl` passes
instead of waiting once. Each of those calls is cheap, and a client that wants a longer delay
can back off. The client loop in recipe 8.5 stops after 5 attempts, so it should grow its
delay between attempts.

Not chosen: the time left on the lock. Every store would have to return it, and it says when
a crashed request's key frees up, not when a running one finishes.

## Acceptance criteria

- [x] `in_progress`, `released` and `timeout` answer `409` with `Retry-After: 1`.
- [x] `response_unavailable` still has no `Retry-After`.
- [x] README 5.1 and recipe 8.5 updated (the loop backs off).

## Blocked by

—

## Comments

**2026-12-12 (implemented):** Always `1`, whatever the cause. Recipe 8.5 doubles the wait on each attempt.
