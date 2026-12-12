# Slice 074 — Configuration mistakes that only show up per request should fail startup

> Source: usage-simplification review (2026-12-12) · Type: AFK
> Status: done

Severity: **medium**. The library already checks most mistakes at startup; these slip
through and then fail every request or message.

## What to build

| Mistake | Today | Check |
|---|---|---|
| `fieldPath` isn't a valid JSONPath (`$.[id`) | Every request gets `400 key_required` | Compile it in `IdempotentAnnotationChecks` |
| `fieldPath` can match several values (`$..id`) | Every request gets `400 key_required` | Reject a path that isn't definite, same place |
| `default-when-in-progress` or `default-on-store-failure` set to `DEFAULT` | `500` per request (probed for the first) | Reject when the properties are bound |
| `@JmsListener` with a header that isn't a valid property name (`X-Idempotency-Key`) | Artemis refuses to send the property; a message without it is dead-lettered | The JMS validator requires a valid Java identifier |
| The `idempotency_record` table doesn't exist | The first request fails | The Postgres module queries the table once at startup |

The table check is the follow-up ADR 0007 already mentions. One blunt rule: if the module is
active, the table must exist, whether or not an endpoint uses that store (the cleanup job
needs it anyway). Run it after all singletons are created, so the application's migrations
have run, and point to the shipped script in the message. Only a missing table fails
startup. If the database can't be reached, log a `WARN` and continue: that is an outage, and
`onStoreFailure` covers it.

*Gives up:* an application that has the Postgres module but creates the table after startup
no longer starts.

The existing per-request guards (`PolicyResolver.requireResolved` and the messaging
validator's own `DEFAULT` check) can go once the properties are checked.

## Acceptance criteria

- [x] Each mistake in the table fails startup with a message naming the method, property or script.
- [x] A valid, definite `fieldPath` still starts, including array indexes (`$.items[0].id`).
- [x] With the table created by a Flyway migration in the same startup, the application starts.
- [x] With the database unreachable, the table check logs and doesn't fail startup.
- [x] README troubleshooting rows updated, and ADR 0007's consequence points here.

## Blocked by

—

## Comments

**2026-12-12 (implemented):** The table check is `PostgresSchemaCheck`. It runs after all singletons are initialized, so after Flyway, and only a missing table is fatal. It looks for the table, not its columns.
