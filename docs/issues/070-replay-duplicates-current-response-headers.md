# Slice 070 — Replay duplicates headers already on the response (breaks CORS, two `X-Trace-Id`)

> Source: spike handoff, `blocks-error-handler` × `blocks-idempotency` (2026-12-12), extended by a probe in this repo · Type: AFK
> Status: done

Severity: **high** for browser clients on another origin, medium otherwise. Affects
every store: capture and replay are in the web module.

## What to build

`ResponseCapture` stores every response header outside the denylist, including those
set by filters and by Spring's CORS support, not just the handler's.
`ResponseReplayer` then adds them with `addHeader` to a response on which the same
filters have already set theirs, so the header goes out twice.

**CORS.** Probe against `c4845db`: in-memory store, MockMvc, a controller with
`@CrossOrigin(origins = {a, b}, allowCredentials = "true")`, same key throughout:

| Request | `Access-Control-Allow-Origin` | `Access-Control-Allow-Credentials` |
|---|---|---|
| First, origin `a` | `a` | `true` |
| Replay, origin `a` | `a`, `a` | `true`, `true` |
| Replay, origin `b` | `b`, `a` | `true`, `true` |

Browsers reject a response with more than one `Access-Control-Allow-Origin`, so
the client's retry, the case this library exists for, fails there.

**Tracing.** Reported by the spike on Postgres and Redis: with `blocks-error-handler`
tracing on, a replay carries two `X-Trace-Id` headers, the current request's and the
original's, and a client may read either.

Adding `X-Trace-Id` to the denylist, as the handoff proposes, fixes only the second.
Change the replay instead:

- In `ResponseReplayer`, after setting the status, **skip a stored header the current
  response already has**. The current request's value wins, with no exceptions.
- Apply the denylist at replay as well as at capture, so a changed denylist also
  covers records stored before the change (up to the TTL, 24h by default).
- Add `X-Trace-Id` to the default `idempotency.replay.header-denylist`. The first rule
  isn't enough alone: if the current request has no trace id, the original's would be
  replayed as if it were current.

The check has to come after `setStatus`, because `blocks-error-handler`'s filter adds
its header when the status is set.

Accepted trade-off: if a filter and the handler both set a header (say
`Cache-Control`, or `Vary` on a CORS request), the replay carries only the filter's
value. Today it carries both.

Considered and not chosen:

- Put `Access-Control-*` on the denylist. An application that sets those headers in
  the handler itself would lose them on replay.
- Store only headers that changed since `preHandle`. Filters that add theirs later,
  such as the trace filter, would still be stored, and existing records would keep
  duplicating.

## Acceptance criteria

- [x] A cross-origin replay carries exactly one `Access-Control-Allow-Origin`, the current request's origin, and one `Access-Control-Allow-Credentials`.
- [x] A header set by a filter, both before the handler and when the status is set, appears once on replay with the current request's value.
- [x] A handler header with several values (e.g. `Link`) is still replayed in full.
- [x] `X-Trace-Id` isn't replayed by default, even when the current request has none.
- [x] A record stored with a header that is now on the denylist replays without it.
- [x] README updated: the `idempotency.replay.header-denylist` row (default and that it applies at replay) and the description of a replay (headers already on the response win, so it isn't strictly verbatim). `CONTEXT.md`'s "Replayed response" matches.

## Blocked by

—

## Comments

- 2026-12-12 — Implemented in `ResponseReplayer`, which now takes the denylist and
  shares its construction with `ResponseCapture`. Covered by
  `ReplayHeadersEndToEndTest` (CORS, headers a filter sets before the handler and on
  the status, `X-Trace-Id`, the handler's own headers) and `ResponseReplayerTest`
  (records stored before a denylist change). An application that sets
  `idempotency.replay.header-denylist` itself replaces the default, so it has to add
  `X-Trace-Id` to its own list.
