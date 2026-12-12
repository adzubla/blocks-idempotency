# Slice 075 — Use `Idempotency-Key` as the default header name

> Source: usage-simplification review (2026-12-12) · Type: AFK
> Status: done

Severity: **medium**. Cheap now and breaking after the first release.

## What to build

`Idempotent.IDEMPOTENCY_KEY_HEADER` is `X-Idempotency-Key`, but README recipe 8.4 uses
`Idempotency-Key` and the sample error text says "Send an Idempotency-Key header". A reader
can't tell which one to send.

Change the constant to `Idempotency-Key`, the name used by the IETF draft and by well-known
payment APIs, and use it everywhere. It also matches the library's own response headers
(`Idempotency-Replayed`, `Idempotency-Reject-Reason`).

*Gives up:* clients that already send `X-Idempotency-Key` to an endpoint using the constant
must change, or the endpoint must set `header = "X-Idempotency-Key"`. The old name isn't
accepted as a fallback.

JMS property names can't contain hyphens; its default is part of 076.

## Acceptance criteria

- [x] The constant is `Idempotency-Key`, and an endpoint using it reads the key from that header.
- [x] README, `CONTEXT.md`, the PRD and javadoc use one name. Finished issues are left as they are.

## Blocked by

—

## Comments

**2026-12-12 (implemented):** No fallback for the old name, since the library is unreleased.
