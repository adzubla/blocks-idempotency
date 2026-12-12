package io.adzubla.blocks.idempotency.store.postgres;

import io.adzubla.blocks.idempotency.model.EffectiveKey;

import java.time.Duration;

/** Cleans up after a test that leaves a reservation unresolved on the test thread, to simulate a crash. */
final class LeftoverReservation {

    private static final EffectiveKey THROWAWAY = new EffectiveKey("/cleanup", "POST", "", "throwaway");

    private LeftoverReservation() {
    }

    /** The next {@code reserve()} on a thread rolls back whatever was left on it. */
    static void rollBack(PostgresIdempotencyStore store) {
        store.reserve(THROWAWAY, "fp", Duration.ofSeconds(30)).fenceToken()
                .ifPresent(token -> store.release(THROWAWAY, token));
    }
}
