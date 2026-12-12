# Slice 076 — A bare `@Idempotent` uses the default header

> Source: usage-simplification review (2026-12-12) · Type: AFK
> Status: done

Severity: **medium**. Every endpoint repeats the same attribute today.

## What to build

`@Idempotent` with neither `header` nor `fieldPath` fails startup, so every use in the README
spells out `header = Idempotent.IDEMPOTENCY_KEY_HEADER`. Make the default header the meaning
of neither:

```java
@PostMapping("/orders")
@Idempotent
ResponseEntity<Order> create(@RequestBody OrderRequest request) { ... }
```

- HTTP, Kafka and RabbitMQ use `Idempotency-Key`. JMS uses `IdempotencyKey`, because its
  property names can't contain hyphens.
- Setting both attributes still fails startup.
- Today "no header" means "use `fieldPath`" in `IdempotentAnnotationChecks.keyStrategy`,
  `IdempotencyInterceptor.preHandle` and `AbstractMessagingIdempotencyAdvice`. All three
  must ask for `fieldPath` instead.

*Gives up:* forgetting the attribute is no longer reported at startup. The mistake still
shows on the first call, as `400 key_required`.

## Acceptance criteria

- [x] A bare `@Idempotent` endpoint reads `Idempotency-Key`: replay, collision and `400` when missing all work.
- [x] A bare `@Idempotent` listener works on Kafka, RabbitMQ (`Idempotency-Key`) and JMS (`IdempotencyKey`).
- [x] Setting both attributes still fails startup.
- [x] The startup log shows the header actually used.
- [x] README quick start, 3.3 and the recipes use the bare form where they used the constant.

## Blocked by

- [075](075-default-header-name.md)

## Comments

**2026-12-12 (implemented):** The JMS default is `JmsHeaderKeyStrategy.DEFAULT_PROPERTY`.
