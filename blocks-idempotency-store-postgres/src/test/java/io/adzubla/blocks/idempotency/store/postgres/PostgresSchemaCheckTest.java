package io.adzubla.blocks.idempotency.store.postgres;

import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Every end-to-end test also runs the check, with a table its own startup migrates. */
@Testcontainers
class PostgresSchemaCheckTest {

    @Container
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");

    @Test
    void aMissingTableFailsStartupPointingToTheScript() {
        DriverManagerDataSource dataSource = dataSource(POSTGRES.getJdbcUrl());

        assertThatThrownBy(() -> check(dataSource)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Table idempotency_record does not exist")
                .hasMessageContaining("META-INF/blocks-idempotency/postgres/V1__idempotency_record.sql");

        PostgresTestSchema.migrate(dataSource);
        assertThatCode(() -> check(dataSource)).doesNotThrowAnyException();
    }

    @Test
    void anUnreachableDatabaseDoesNotFailStartup() {
        assertThatCode(() -> check(dataSource("jdbc:postgresql://localhost:1/none"))).doesNotThrowAnyException();
    }

    private static void check(DriverManagerDataSource dataSource) {
        new PostgresSchemaCheck(new JdbcTemplate(dataSource)).afterSingletonsInstantiated();
    }

    private static DriverManagerDataSource dataSource(String url) {
        return new DriverManagerDataSource(url, POSTGRES.getUsername(), POSTGRES.getPassword());
    }
}
