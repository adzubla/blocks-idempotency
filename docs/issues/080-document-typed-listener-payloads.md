# Slice 080 — Listeners can already receive typed payloads: test and document it

> Source: usage-simplification review (2026-12-12) · Type: AFK
> Status: done

Severity: **low**. Documentation and tests only.

## What to build

README 5.2 and recipe 8.4 tell users to accept the raw `ConsumerRecord` and deserialize by
hand. That isn't necessary. The listener must accept the raw message, but it can take the
converted payload as well. Probe against `4517294`:

```java
@Idempotent(header = "X-Idempotency-Key")
@KafkaListener(id = "orders-listener", topics = "orders")
void onOrder(@Payload Order order, ConsumerRecord<String, String> record) { ... }
```

With `StringDeserializer` and a `StringJacksonJsonMessageConverter` on the container factory,
`order` arrives converted and the duplicate is skipped. What doesn't work is a
*deserializer* that produces an object, because the raw payload is gone by then.

JMS worked with `@Payload String` plus `Message`; a typed object wasn't tried. RabbitMQ
wasn't tried at all. Test both with their JSON converters before documenting them.

## Acceptance criteria

- [x] One test per broker: a typed `@Payload` next to the raw message arrives converted, and a duplicate is skipped.
- [x] README 5.2, 5.3, 5.4 and recipe 8.4 show the typed form first, with the converter it needs. If it doesn't work on a broker, the README says so.

## Blocked by

—

## Comments

**2026-12-12 (implemented):** Works on the three brokers. JMS needs more setup: its converter takes the payload type from a message property, not from the listener parameter, and the README shows it.
