# 0008 — Rejections carry their own RFC 9457 response

Status: accepted (2026-12-02), amended 2026-12-13 (how an application changes the `type`)

## Context

Until now every non-2xx idempotency response had an empty body: the status and
`Idempotency-Reject-Reason` (ADR 0002), plus `Retry-After` on the retryable 409.
`IdempotencyException` was a plain `RuntimeException`, and the library's
`IdempotencyExceptionHandler` advice, at `LOWEST_PRECEDENCE` so applications can
override it, built that response.

A spike combining this library with an error-handling library
(`blocks-error-handler`) showed two problems:

- **Every rejection became a 500.** The error handler's advice is also at
  `LOWEST_PRECEDENCE` and has an `@ExceptionHandler(Exception.class)` catch-all.
  Spring's `ExceptionHandlerExceptionResolver` takes the *first* advice, in order,
  with any matching handler; with equal order, bean registration decides, and the
  catch-all won. No `@Order` value fixes this for both libraries: one would have to
  give up being overridable by plain application advice.
- **An empty body breaks the application's error contract.** An API whose clients
  branch on a `code` in a Problem Details body can't tell an idempotency 409 (retry
  with the same key) from a business 409 without reading a header the rest of its
  errors don't use.

Every application that combined the two had to copy a bridging advice.

## Decision

`IdempotencyException` extends Spring's `ErrorResponseException`, so each
rejection carries its whole response:

- the status and the headers (`Idempotency-Reject-Reason`, and `Retry-After` on
  `IdempotencyConflictException`), unchanged from ADR 0002;
- a `ProblemDetail` body with a stable `code` property, `IDEMPOTENCY_<REASON>`
  (`IDEMPOTENCY_COLLISION`, `IDEMPOTENCY_IN_PROGRESS`, ...), and a `type` of
  `urn:problem-type:idempotency-<reason>`;
- `title` and `detail` with message codes `error.idempotency-<reason>.title` and
  `.detail`, defaulting to the library's own bundle (English and pt_BR) and
  overridable from the application's `MessageSource`.

`IdempotencyExceptionHandler` answers with that response, as
`application/problem+json`, by default. There is no switch back to the empty body:
the headers are unchanged, so a client that ignored the body is unaffected, and a
second mode would bring the advice-order dependence back (see below).

## Considered options

- **Keep the empty body as the default, `problem+json` behind a property**
  (rejected). With an error handler built on `ResponseEntityExceptionHandler` in
  the application, which advice runs first is still decided by bean order: one
  answers with a body and `code`, the other without. The result is only
  independent of order when both produce the same response.
- **Raise this library's advice above `LOWEST_PRECEDENCE`** (rejected). It fixes the
  500 but not the missing `code`, and an application would then need `@Order` to
  override the library's advice.
- **A bridge in one of the libraries**, e.g. an auto-configuration in the error
  handler that knows `IdempotencyException` (rejected). It couples the libraries,
  and every new library would need its own bridge.

## Consequences

- Any advice that handles `ErrorResponseException` - this library's, Spring's
  `ResponseEntityExceptionHandler`, or an application error handler built on it -
  produces the same status, headers and body, so advice order no longer matters.
  An error handler that keeps a `code` already set on the body (as
  `blocks-error-handler` does) passes it through.
- The body of every rejection changes from empty to Problem Details. This is a
  change to the public contract.
- The default texts are resolved when the exception is created, from the
  request's locale (the interceptor runs inside the `DispatcherServlet`, which
  has already set it); an application `MessageSource` overrides them when the
  response is written.
- The library always sets a `type` of `urn:problem-type:idempotency-<reason>` and
  has no setting for it. An application that wants resolvable types (e.g.
  `https://api.example.com/problems/...`) has three ways (amended 2026-12-13; this
  used to name only the last):
  - An error handler that maps the `urn:problem-type:` prefix to a base URI of its
    own. `blocks-error-handler` does, with `blocks.error.problem-type.base-uri`. It
    relies on this prefix, so the prefix must not change.
  - Spring's message code `problemDetail.type.<exception class>` in the
    application's `MessageSource`. It is per class, so the three reasons of
    `IdempotencyConflictException` share one `type`.
  - Its own advice.
