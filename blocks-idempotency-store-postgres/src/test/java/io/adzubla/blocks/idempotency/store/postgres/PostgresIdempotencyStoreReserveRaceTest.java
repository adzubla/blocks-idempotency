package io.adzubla.blocks.idempotency.store.postgres;

import io.adzubla.blocks.idempotency.model.EffectiveKey;
import io.adzubla.blocks.idempotency.model.IdempotencyRecord;
import io.adzubla.blocks.idempotency.model.RecordState;
import io.adzubla.blocks.idempotency.model.ReservationResult;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.AdditionalMatchers.not;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The record a reservation lost to can expire, or be deleted by a purge job, before
 * {@code reserve()} reads it back
 * (docs/issues/029-store-reserve-conflict-vanished-record-500.md). Either way the caller
 * gets an existing record, never an exception.
 *
 * <p>Pure Mockito, no Postgres: the statements are told apart by their SQL text.
 */
@SuppressWarnings("unchecked")
class PostgresIdempotencyStoreReserveRaceTest {

    private final EffectiveKey key = new EffectiveKey("/orders", "POST", "", "key-1");
    private final JdbcTemplate jdbc = mock(JdbcTemplate.class);
    private final PlatformTransactionManager transactionManager = mock(PlatformTransactionManager.class);
    private final TransactionStatus status = mock(TransactionStatus.class);
    private final PostgresIdempotencyStore store =
            new PostgresIdempotencyStore(jdbc, transactionManager, Duration.ofSeconds(2));

    @Test
    void aRecordThatExpiresAfterTheLostConflictIsStillRead() {
        loseTheConflict();
        IdempotencyRecord expired = new IdempotencyRecord(RecordState.IN_PROGRESS, "other-fp", null);
        when(jdbc.query(not(contains("expires_at > clock_timestamp()")), any(RowMapper.class), any(Object[].class)))
                .thenReturn(List.of(expired));

        ReservationResult result = store.reserve(key, "fp", Duration.ofSeconds(30));

        assertThat(result.existing()).contains(expired);
        verify(transactionManager).commit(status);
    }

    @Test
    void aRecordDeletedAfterTheLostConflictIsReportedAsInProgress() {
        loseTheConflict();
        when(jdbc.query(contains("SELECT fingerprint"), any(RowMapper.class), any(Object[].class)))
                .thenReturn(List.of());

        ReservationResult result = store.reserve(key, "fp", Duration.ofSeconds(30));

        assertThat(result.outcome()).isEqualTo(ReservationResult.Outcome.EXISTS);
        assertThat(result.existing()).contains(new IdempotencyRecord(RecordState.IN_PROGRESS, "fp", null));
        verify(transactionManager).commit(status);
    }

    private void loseTheConflict() {
        when(transactionManager.getTransaction(any())).thenReturn(status);
        when(jdbc.queryForObject(contains("INSERT INTO"), any(RowMapper.class), any(Object[].class))).thenReturn(0L);
    }
}
