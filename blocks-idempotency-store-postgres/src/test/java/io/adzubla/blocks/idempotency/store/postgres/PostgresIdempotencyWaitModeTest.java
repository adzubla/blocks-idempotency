package io.adzubla.blocks.idempotency.store.postgres;

import com.zaxxer.hikari.HikariDataSource;
import io.adzubla.blocks.idempotency.annotation.Idempotent.OnStoreFailure;
import io.adzubla.blocks.idempotency.annotation.Idempotent.WhenInProgress;
import io.adzubla.blocks.idempotency.engine.EngineDecision;
import io.adzubla.blocks.idempotency.engine.IdempotencyEngine;
import io.adzubla.blocks.idempotency.engine.RejectReason;
import io.adzubla.blocks.idempotency.metrics.NoOpIdempotencyMetrics;
import io.adzubla.blocks.idempotency.model.CachedResponse;
import io.adzubla.blocks.idempotency.model.EffectiveKey;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Covers {@link PostgresIdempotencyStore#await}, which blocks on the row's own lock
 * rather than polling like every other store: the primary's uncommitted row is
 * invisible to a {@code find()}, so the inherited default would report the key as
 * released at once instead of waiting for the primary's response.
 *
 * <p>{@code waiterStore} is given a short {@code lockTimeout} so its own
 * contended {@code reserve()} gives up quickly and falls through to {@code
 * whenInProgress=WAIT}'s {@code await()} path, rather than resolving via
 * {@code reserve()}'s own blocking first (Slice 018) - the thing this test is
 * actually meant to exercise.
 */
@Testcontainers
class PostgresIdempotencyWaitModeTest {

    private static final Duration LOCK_TTL = Duration.ofSeconds(30);
    private static final Duration RESPONSE_TTL = Duration.ofSeconds(30);
    private static final Duration WAIT_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration PRIMARY_COMPLETION_DELAY = Duration.ofMillis(300);
    private static final Duration WAITER_RESERVE_LOCK_TIMEOUT = Duration.ofMillis(100);

    @Container
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");

    private static HikariDataSource dataSource;
    private static DataSourceTransactionManager transactionManager;

    private PostgresIdempotencyStore primaryStore;
    private PostgresIdempotencyStore waiterStore;
    private IdempotencyEngine primaryEngine;
    private IdempotencyEngine waiterEngine;

    @BeforeAll
    static void migrate() {
        dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(POSTGRES.getJdbcUrl());
        dataSource.setUsername(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());
        dataSource.setMaximumPoolSize(4);
        transactionManager = new DataSourceTransactionManager(dataSource);

        PostgresTestSchema.migrate(dataSource);
    }

    @AfterAll
    static void closeDataSource() {
        dataSource.close();
    }

    @BeforeEach
    void setUp() {
        primaryStore = new PostgresIdempotencyStore(new JdbcTemplate(dataSource), transactionManager, LOCK_TTL);
        waiterStore = new PostgresIdempotencyStore(new JdbcTemplate(dataSource), transactionManager, WAITER_RESERVE_LOCK_TIMEOUT);
        primaryEngine = new IdempotencyEngine(primaryStore, NoOpIdempotencyMetrics.INSTANCE);
        waiterEngine = new IdempotencyEngine(waiterStore, NoOpIdempotencyMetrics.INSTANCE);
    }

    @AfterEach
    void cleanUpDanglingReservations() {
        LeftoverReservation.rollBack(primaryStore);
        LeftoverReservation.rollBack(waiterStore);
    }

    @Test
    void aWaitModeCallerObservesTheRowsLockReleaseRatherThanPolling() throws Exception {
        EffectiveKey key = new EffectiveKey("/orders", "POST", "", "wait-native-1");
        CachedResponse response = new CachedResponse(201, Map.of(), "{\"id\":1}".getBytes());
        CountDownLatch primaryReserved = new CountDownLatch(1);

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Void> primary = executor.submit(() -> {
                EngineDecision decision = primaryEngine.before(key, "fp", LOCK_TTL, OnStoreFailure.OPEN, WhenInProgress.REJECT, WAIT_TIMEOUT);
                String fenceToken = ((EngineDecision.Proceed) decision).fenceToken();
                primaryReserved.countDown();
                Thread.sleep(PRIMARY_COMPLETION_DELAY.toMillis());
                primaryEngine.complete(key, fenceToken, response, RESPONSE_TTL);
                return null;
            });
            assertThat(primaryReserved.await(5, TimeUnit.SECONDS)).isTrue();

            long start = System.nanoTime();
            EngineDecision waiterDecision = waiterEngine.before(key, "fp", LOCK_TTL, OnStoreFailure.OPEN, WhenInProgress.WAIT, WAIT_TIMEOUT);
            Duration elapsed = Duration.ofNanos(System.nanoTime() - start);

            primary.get(5, TimeUnit.SECONDS);

            assertThat(waiterDecision).isInstanceOf(EngineDecision.Replay.class);
            assertThat(((EngineDecision.Replay) waiterDecision).response()).isEqualTo(response);
            // Close to the primary's own completion delay, nowhere near the wait timeout.
            assertThat(elapsed).isLessThan(Duration.ofSeconds(2));
        } finally {
            executor.shutdown();
        }
    }

    @Test
    void aWaitModeCallerObservesAPrimarysRollbackAsReleased() throws Exception {
        EffectiveKey key = new EffectiveKey("/orders", "POST", "", "wait-native-2");
        CountDownLatch primaryReserved = new CountDownLatch(1);

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Void> primary = executor.submit(() -> {
                EngineDecision decision = primaryEngine.before(key, "fp", LOCK_TTL, OnStoreFailure.OPEN, WhenInProgress.REJECT, WAIT_TIMEOUT);
                String fenceToken = ((EngineDecision.Proceed) decision).fenceToken();
                primaryReserved.countDown();
                Thread.sleep(PRIMARY_COMPLETION_DELAY.toMillis());
                primaryEngine.release(key, fenceToken);
                return null;
            });
            assertThat(primaryReserved.await(5, TimeUnit.SECONDS)).isTrue();

            EngineDecision waiterDecision = waiterEngine.before(key, "fp", LOCK_TTL, OnStoreFailure.OPEN, WhenInProgress.WAIT, WAIT_TIMEOUT);
            primary.get(5, TimeUnit.SECONDS);

            assertThat(waiterDecision).isInstanceOf(EngineDecision.Reject.class);
            assertThat(((EngineDecision.Reject) waiterDecision).reason()).isEqualTo(RejectReason.RELEASED);
        } finally {
            executor.shutdown();
        }
    }
}
