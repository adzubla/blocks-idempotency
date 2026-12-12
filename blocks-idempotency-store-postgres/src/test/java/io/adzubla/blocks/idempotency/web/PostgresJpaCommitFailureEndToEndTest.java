package io.adzubla.blocks.idempotency.web;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.store.postgres.PostgresIdempotencyStore;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.orm.jpa.JpaTransactionManager;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * JPA flushes {@code save()} at commit, which the Postgres store does after the handler
 * has returned. An ordinary unique violation must still reach the application's advice
 * (ADR 0009).
 */
@Testcontainers
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.MOCK,
        classes = PostgresJpaCommitFailureEndToEndTest.TestApplication.class,
        properties = {"idempotency.default-store=" + PostgresIdempotencyStore.QUALIFIER,
                "spring.autoconfigure.exclude="})
@AutoConfigureMockMvc
class PostgresJpaCommitFailureEndToEndTest {

    @Container
    @ServiceConnection
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Test
    void aUniqueViolationFlushedAtCommitIsAnsweredByTheApplicationsAdvice() throws Exception {
        assertThat(transactionManager).isInstanceOf(JpaTransactionManager.class);
        send("jpa-1", "A-1").andExpect(status().isCreated());

        send("jpa-2", "A-1")
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("DUPLICATE_VALUE"))
                .andExpect(header().doesNotExist("Location"));

        assertThat(jdbc.queryForObject("SELECT count(*) FROM test_jpa_orders", Integer.class)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM idempotency_record WHERE idempotency_key = 'jpa-2'", Integer.class)).isZero();

        // The conflict is gone: the same key executes again instead of replaying the error.
        jdbc.update("DELETE FROM test_jpa_orders");
        send("jpa-2", "A-1").andExpect(status().isCreated()).andExpect(header().doesNotExist("Idempotency-Replayed"));
    }

    private ResultActions send(String key, String reference) throws Exception {
        return mockMvc.perform(post("/jpa-orders").header(Idempotent.IDEMPOTENCY_KEY_HEADER, key)
                .contentType(MediaType.APPLICATION_JSON).content("{\"reference\":\"" + reference + "\"}"));
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @EnableJpaRepositories(considerNestedRepositories = true)
    static class TestApplication {

        @Bean
        OrdersController ordersController(OrderRepository orders) {
            return new OrdersController(orders);
        }

        @Bean
        Advice advice() {
            return new Advice();
        }
    }

    @RestController
    static class OrdersController {

        private final OrderRepository orders;

        OrdersController(OrderRepository orders) {
            this.orders = orders;
        }

        @Idempotent(header = Idempotent.IDEMPOTENCY_KEY_HEADER)
        @PostMapping("/jpa-orders")
        ResponseEntity<Map<String, Object>> create(@RequestBody Map<String, String> body) {
            JpaOrder order = orders.save(new JpaOrder(UUID.randomUUID(), body.get("reference")));
            return ResponseEntity.status(HttpStatus.CREATED).header("Location", "/jpa-orders/" + order.id).body(Map.of("created", true));
        }
    }

    @RestControllerAdvice
    static class Advice {

        @ExceptionHandler(DataIntegrityViolationException.class)
        ProblemDetail duplicate(DataIntegrityViolationException ex) {
            ProblemDetail problem = ProblemDetail.forStatus(HttpStatus.CONFLICT);
            problem.setProperty("code", "DUPLICATE_VALUE");
            return problem;
        }
    }

    interface OrderRepository extends JpaRepository<JpaOrder, UUID> {
    }

    @Entity
    @Table(name = "test_jpa_orders")
    static class JpaOrder {

        @Id
        private UUID id;
        private String reference;

        protected JpaOrder() {
        }

        JpaOrder(UUID id, String reference) {
            this.id = id;
            this.reference = reference;
        }
    }
}
