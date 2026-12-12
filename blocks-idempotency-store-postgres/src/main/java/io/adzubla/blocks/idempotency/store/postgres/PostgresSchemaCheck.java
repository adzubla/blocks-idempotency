package io.adzubla.blocks.idempotency.store.postgres;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.sql.SQLException;

/**
 * Fails startup if the {@code idempotency_record} table doesn't exist, since the application
 * has to create it (ADR 0007). Otherwise the first {@code @Idempotent} request would find out.
 *
 * <p>Runs after every singleton is initialized, so after the application's own migrations.
 * Any other failure is only logged: an unreachable database is an outage, which {@code
 * onStoreFailure} covers, not a configuration mistake.
 */
public class PostgresSchemaCheck implements SmartInitializingSingleton {

    private static final Logger log = LoggerFactory.getLogger(PostgresSchemaCheck.class);

    private static final String UNDEFINED_TABLE = "42P01";

    private final JdbcTemplate jdbc;

    public PostgresSchemaCheck(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public void afterSingletonsInstantiated() {
        try {
            jdbc.execute("SELECT 1 FROM idempotency_record LIMIT 0");
        } catch (DataAccessException e) {
            if (e.getRootCause() instanceof SQLException sql && UNDEFINED_TABLE.equals(sql.getSQLState())) {
                throw new IllegalStateException("Table idempotency_record does not exist. Add the script "
                        + "META-INF/blocks-idempotency/postgres/V1__idempotency_record.sql, from the blocks-idempotency-store-postgres "
                        + "jar, to your migrations", e);
            }
            log.warn("Could not check that the idempotency_record table exists", e);
        }
    }
}
