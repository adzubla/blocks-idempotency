# Slice 073 — A redirect counts as a failure: on Postgres the handler's writes are undone

> Source: usage-simplification review (2026-12-12) · Type: AFK
> Status: done

Severity: **high** for handlers that answer a POST with a redirect, on Postgres.

## What to build

`IdempotencyInterceptor.afterCompletion` releases the key for anything outside `2xx`, and on
Postgres releasing rolls back the transaction the handler wrote in.

Probe against `4517294`: a `@Transactional` handler that inserts a row and answers
`303 Location: /orders/1` leaves no row, so the client is sent to an order that doesn't
exist. On the in-memory store (and so on Redis) the key is released and a retry creates the
order again.

- Treat every status below 400 as success: cached, committed and replayed, `Location`
  included.
- Keep releasing the key for `4xx`, `5xx` and exceptions.

A `4xx` still rolls back, which also surprises: a handler that records a declined payment
and answers `402` loses the record (same probe). Keep the rule, since an error response
must leave the key free for a genuine retry, but document it plainly: on Postgres, a write
that must survive an error response needs its own transaction
(`@Transactional(propagation = REQUIRES_NEW)`).

*Gives up:* a handler that reports a failure with a redirect (back to a form, say) now has
that answer cached until the TTL. It should answer `4xx`, or not be `@Idempotent`.

## Acceptance criteria

- [x] A `303` from a Postgres-backed handler keeps the handler's writes, and a retry replays the `303` with its `Location` without running the handler.
- [x] A `303` is cached and replayed on the in-memory and Redis stores.
- [x] A `4xx`, a `5xx` or an exception still releases the key and, on Postgres, rolls back.
- [x] A `REQUIRES_NEW` write survives a `402` on Postgres.
- [x] README (4.1, 5.1 with the status table, 6.4, recipe 8.2), `CONTEXT.md` "Caching by status" and ADR 0003 updated, including the 4xx rollback.

## Blocked by

—

## Comments

**2026-12-12 (implemented):** The key is released only by an exception or a status of 400 or more. `CapturingHttpServletResponse` also had to take over `sendRedirect`: Spring's wrapper sends the redirect at once, before the store commits, so a `redirect:` view would have reached the client even when the commit failed. `RedirectResponseEndToEndTest` covers both forms over a real servlet container.
