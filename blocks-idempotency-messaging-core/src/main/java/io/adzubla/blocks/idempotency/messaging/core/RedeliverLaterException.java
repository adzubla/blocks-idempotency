package io.adzubla.blocks.idempotency.messaging.core;

/**
 * Thrown from an {@code @Idempotent} message listener, without invoking it, when the delivery can't
 * be processed now but can be later: the store is unavailable and the posture is {@code
 * onStoreFailure=CLOSED}, or the key is still in progress ({@link DeliveryInProgressException}).
 * The delivery isn't acked, so the broker redelivers it.
 *
 * <p>It is the one type to give a longer retry than ordinary listener failures. The Kafka module
 * does so by default. On RabbitMQ and JMS the broker decides how often and how soon to redeliver.
 */
public class RedeliverLaterException extends RuntimeException {

    public RedeliverLaterException(String message) {
        super(message);
    }
}
