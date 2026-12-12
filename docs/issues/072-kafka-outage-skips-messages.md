# Slice 072 — Kafka: a store outage or a stale lock skips messages with the default error handler

> Source: usage-simplification review (2026-12-12) · Type: AFK
> Status: done

Severity: **high**. A message is lost with the default configuration.

## What to build

When the store is down (`onStoreFailure = CLOSED`, the default) or the key is still in
progress, the Kafka advice throws and relies on the container to redeliver. Spring Kafka's
default error handler retries 9 times with no delay, then logs and skips the record.

Probe against `4517294`, embedded broker, default error handler:

| Scenario | Listener ran |
|---|---|
| Store down for 4 s | yes |
| Store down for 20 s | **no, message skipped** |
| Stale lock of 30 s (the default `lock-ttl`) | **no, message skipped** |
| Stale lock of 30 s, unlimited retries for `DeliveryInProgressException` | yes |

README recipe 8.4 retries for 50 s in total, so it covers a stale lock but not a longer
outage. An application can't give an outage its own retry rule either, because
`failClosed()` throws a plain `IllegalStateException` in all three messaging modules.

- Add one exception type in `messaging-core` meaning "not processed, redeliver later".
  `DeliveryInProgressException` extends it, and `failClosed()` throws it (or a subtype) on
  Kafka, RabbitMQ and JMS.
- The Kafka module registers a `DefaultErrorHandler` bean, only when the application
  declares no `CommonErrorHandler`. It retries that exception type without limit, with a
  fixed 1 s delay, and keeps Spring Kafka's default for every other exception. The listener
  exception arrives wrapped, so look through the causes.

*Gives up:* the partition waits while the store is down, which is what `CLOSED` means.
Spring Boot only applies the bean to the container factory it configures itself, so an
application that builds its own factory, or has its own error handler, still has to handle
this exception type.

RabbitMQ and JMS retry limits belong to the broker, so for them this stays documentation.

## Acceptance criteria

- [x] With no error handler configured, a message sent during a store outage that outlasts the default 9 retries is processed once the store is back. Same for a key held by a stale lock.
- [x] Any other listener exception is still retried as Spring Kafka does by default.
- [x] An application-declared `CommonErrorHandler` replaces the library's.
- [x] A store outage throws the new exception type on Kafka, RabbitMQ and JMS.
- [x] README 5.5, recipe 8.4 and the troubleshooting row updated: the recipe no longer needs its own error handler. "Gives up within milliseconds" is corrected (the probe survived a 4 s outage).

## Blocked by

—

## Comments

**2026-12-12 (implemented):** `RedeliverLaterException` covers a store outage and a key in progress on all three brokers. `KafkaErrorHandlers.redeliverLaterWithoutLimit()` is registered as `idempotencyKafkaErrorHandler`, and Spring Boot gives it to its container factory. `KafkaBootDefaultsEndToEndTest` keeps the outage and the stale lock up for 12 s; with the old behaviour put back, both tests fail, because Spring Kafka's default handler drops the record after about 4.5 s.

It is not registered with Kafka transactions: a transactional container handles failures in its `AfterRollbackProcessor`, and an error handler would change that for every listener. README 5.2 says what to do there, and with a hand-built container factory.
