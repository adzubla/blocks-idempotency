package io.adzubla.blocks.idempotency.web;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.store.IdempotencyStore;
import io.adzubla.blocks.idempotency.store.InMemoryIdempotencyStore;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

import java.util.Map;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * An application error handler built on Spring's {@link ResponseEntityExceptionHandler}, with a
 * catch-all for {@code Exception}, that runs before the library's advice - as an error-handling
 * library registered at the same precedence may. It answers the idempotency exceptions as
 * {@code ErrorResponseException}s, so the client gets the same response as from the library's
 * advice: no 500, same status, headers, {@code code} and translated texts.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.MOCK,
        classes = CatchAllAdviceFirstEndToEndTest.TestApplication.class,
        properties = "idempotency.default-store=" + InMemoryIdempotencyStore.QUALIFIER)
@AutoConfigureMockMvc
class CatchAllAdviceFirstEndToEndTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    void collisionKeepsItsStatusHeadersAndBody() throws Exception {
        send("key-1", "{\"amount\":10}").andExpect(status().isCreated());

        send("key-1", "{\"amount\":99}")
                .andExpect(status().isUnprocessableContent())
                .andExpect(header().string("Idempotency-Reject-Reason", "collision"))
                .andExpect(header().string("X-Handled-By", "catch-all"))
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.code").value("IDEMPOTENCY_COLLISION"))
                .andExpect(jsonPath("$.type").value("urn:problem-type:idempotency-collision"))
                .andExpect(jsonPath("$.title").value("Idempotency key reused"));
    }

    @Test
    void missingKeyIsTranslated() throws Exception {
        mockMvc.perform(post("/orders").header("Accept-Language", "pt-BR")
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isBadRequest())
                .andExpect(header().string("Idempotency-Reject-Reason", "key_required"))
                .andExpect(header().string("X-Handled-By", "catch-all"))
                .andExpect(jsonPath("$.code").value("IDEMPOTENCY_KEY_REQUIRED"))
                .andExpect(jsonPath("$.title").value("Chave de idempotência obrigatória"));
    }

    private org.springframework.test.web.servlet.ResultActions send(String key, String body) throws Exception {
        return mockMvc.perform(post("/orders")
                .header(Idempotent.IDEMPOTENCY_KEY_HEADER, key)
                .contentType(MediaType.APPLICATION_JSON)
                .content(body));
    }

    @RestControllerAdvice
    @Order(Ordered.HIGHEST_PRECEDENCE)
    static class CatchAllErrorHandler extends ResponseEntityExceptionHandler {

        @Override
        protected ResponseEntity<Object> handleExceptionInternal(Exception ex, Object body,
                org.springframework.http.HttpHeaders headers, org.springframework.http.HttpStatusCode statusCode,
                org.springframework.web.context.request.WebRequest request) {
            headers.set("X-Handled-By", "catch-all");
            return super.handleExceptionInternal(ex, body, headers, statusCode, request);
        }

        @ExceptionHandler(Exception.class)
        ResponseEntity<ProblemDetail> unexpected(Exception ex) {
            return ResponseEntity.internalServerError().body(ProblemDetail.forStatus(HttpStatus.INTERNAL_SERVER_ERROR));
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class TestApplication {

        @Bean(InMemoryIdempotencyStore.QUALIFIER)
        IdempotencyStore idempotencyStore() {
            return new InMemoryIdempotencyStore();
        }

        @Bean
        CatchAllErrorHandler catchAllErrorHandler() {
            return new CatchAllErrorHandler();
        }

        @Bean
        OrdersController ordersController() {
            return new OrdersController();
        }
    }

    @RestController
    static class OrdersController {

        @Idempotent(header = Idempotent.IDEMPOTENCY_KEY_HEADER)
        @PostMapping("/orders")
        ResponseEntity<Map<String, Object>> create(@RequestBody Map<String, Object> body) {
            return ResponseEntity.status(HttpStatus.CREATED).body(Map.of("ok", true));
        }
    }
}
