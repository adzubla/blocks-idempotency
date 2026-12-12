package io.adzubla.blocks.idempotency.web;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.metrics.IdempotencyMetrics;
import io.adzubla.blocks.idempotency.metrics.IdempotencyMetrics.Outcome;
import io.adzubla.blocks.idempotency.store.IdempotencyStore;
import io.adzubla.blocks.idempotency.store.InMemoryIdempotencyStore;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;

/**
 * Outcomes are recorded under the mapping's path pattern, so an endpoint with path
 * variables yields one series; the key itself is still scoped by the actual path.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.MOCK,
        classes = MetricRouteEndToEndTest.TestApplication.class,
        properties = "idempotency.default-store=" + InMemoryIdempotencyStore.QUALIFIER)
@AutoConfigureMockMvc
class MetricRouteEndToEndTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private IdempotencyMetrics metrics;

    @Test
    void replaysOfDifferentPathsAreRecordedUnderOneRoute() throws Exception {
        for (String id : new String[] {"1", "2"}) {
            mockMvc.perform(post("/orders/" + id + "/payment").header(Idempotent.IDEMPOTENCY_KEY_HEADER, "same-key"))
                    .andExpect(header().doesNotExist("Idempotency-Replayed"))
                    .andExpect(content().string("paid " + id));
            mockMvc.perform(post("/orders/" + id + "/payment").header(Idempotent.IDEMPOTENCY_KEY_HEADER, "same-key"))
                    .andExpect(header().string("Idempotency-Replayed", "true"))
                    .andExpect(content().string("paid " + id));
        }

        verify(metrics, times(2)).record(Outcome.REPLAY, "/orders/{id}/payment", "POST");
        verifyNoMoreInteractions(metrics);
    }

    @Configuration
    @EnableAutoConfiguration
    static class TestApplication {

        @Bean(InMemoryIdempotencyStore.QUALIFIER)
        IdempotencyStore inMemoryIdempotencyStore() {
            return new InMemoryIdempotencyStore();
        }

        @Bean
        PaymentController paymentController() {
            return new PaymentController();
        }
    }

    @RestController
    static class PaymentController {

        @Idempotent(header = Idempotent.IDEMPOTENCY_KEY_HEADER)
        @PostMapping("/orders/{id}/payment")
        String pay(@PathVariable("id") String id) {
            return "paid " + id;
        }
    }
}
