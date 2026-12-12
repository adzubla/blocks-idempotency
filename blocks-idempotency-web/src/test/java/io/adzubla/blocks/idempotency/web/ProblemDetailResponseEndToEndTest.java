package io.adzubla.blocks.idempotency.web;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.annotation.Idempotent.OnStoreFailure;
import io.adzubla.blocks.idempotency.fingerprint.Fingerprint;
import io.adzubla.blocks.idempotency.model.EffectiveKey;
import io.adzubla.blocks.idempotency.store.IdempotencyStore;
import io.adzubla.blocks.idempotency.store.InMemoryIdempotencyStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.MessageSource;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.support.StaticMessageSource;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Locale;
import java.util.Map;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * The library's own advice answers every rejection with an RFC 9457 body (ADR 0008):
 * a stable {@code code}, a {@code type}, translated texts the application can override,
 * and the same headers as before.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.MOCK,
        classes = ProblemDetailResponseEndToEndTest.TestApplication.class,
        properties = {"idempotency.default-store=" + InMemoryIdempotencyStore.QUALIFIER,
                "idempotency.max-request-body-size=1KB"})
@AutoConfigureMockMvc
class ProblemDetailResponseEndToEndTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private IdempotencyStore idempotencyStore;

    @AfterEach
    void storeBackUp() {
        ((InMemoryIdempotencyStore) idempotencyStore).setUnavailable(false);
    }

    @Test
    void collisionIs422ProblemJsonWithCodeTypeAndHeader() throws Exception {
        send("collision-1", "{\"amount\":10}").andExpect(status().isCreated());

        send("collision-1", "{\"amount\":99}")
                .andExpect(status().isUnprocessableContent())
                .andExpect(header().string("Idempotency-Reject-Reason", "collision"))
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(422))
                .andExpect(jsonPath("$.code").value("IDEMPOTENCY_COLLISION"))
                .andExpect(jsonPath("$.type").value("urn:problem-type:idempotency-collision"))
                .andExpect(jsonPath("$.title").value("Idempotency key reused"))
                .andExpect(jsonPath("$.detail").value("This idempotency key was already used with a different request."))
                .andExpect(jsonPath("$.instance").value("/orders"));
    }

    @Test
    void textsFollowAcceptLanguage() throws Exception {
        mockMvc.perform(post("/orders").header("Accept-Language", "pt-BR")
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("IDEMPOTENCY_KEY_REQUIRED"))
                .andExpect(jsonPath("$.title").value("Chave de idempotência obrigatória"))
                .andExpect(jsonPath("$.detail").value("Esta requisição exige uma chave de idempotência."));
    }

    @Test
    void anUnknownLocaleGetsEnglish() throws Exception {
        mockMvc.perform(post("/orders").header("Accept-Language", "de")
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(jsonPath("$.title").value("Idempotency key required"));
    }

    @Test
    void theApplicationMessageSourceOverridesTheLibraryTexts() throws Exception {
        mockMvc.perform(post("/orders").header(Idempotent.IDEMPOTENCY_KEY_HEADER, "bad key!")
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isBadRequest())
                .andExpect(header().string("Idempotency-Reject-Reason", "key_invalid"))
                .andExpect(jsonPath("$.code").value("IDEMPOTENCY_KEY_INVALID"))
                .andExpect(jsonPath("$.title").value("Bad idempotency key"))
                // Not overridden: still the library's text.
                .andExpect(jsonPath("$.detail").value("The idempotency key is too long or contains characters that aren't allowed."));
    }

    @Test
    void inProgressIs409WithRetryAfter() throws Exception {
        String body = "{\"amount\":10}";
        EffectiveKey key = new EffectiveKey("/orders", "POST", "", "in-progress-1");
        String fingerprint = Fingerprint.sha256(key.route(), key.handler(), body.getBytes(StandardCharsets.UTF_8));
        idempotencyStore.reserve(key, fingerprint, Duration.ofSeconds(30));

        send("in-progress-1", body)
                .andExpect(status().isConflict())
                .andExpect(header().string("Retry-After", "1"))
                .andExpect(header().string("Idempotency-Reject-Reason", "in_progress"))
                .andExpect(jsonPath("$.code").value("IDEMPOTENCY_IN_PROGRESS"))
                .andExpect(jsonPath("$.type").value("urn:problem-type:idempotency-in-progress"));
    }

    @Test
    void storeDownWithFailClosedIs503() throws Exception {
        ((InMemoryIdempotencyStore) idempotencyStore).setUnavailable(true);

        mockMvc.perform(post("/orders-fail-closed").header(Idempotent.IDEMPOTENCY_KEY_HEADER, "down-1")
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(header().string("Idempotency-Reject-Reason", "store_unavailable"))
                .andExpect(jsonPath("$.code").value("IDEMPOTENCY_STORE_UNAVAILABLE"));
    }

    @Test
    void requestTooLargeIs413() throws Exception {
        send("too-large-1", "{\"pad\":\"" + "x".repeat(2048) + "\"}")
                .andExpect(status().isContentTooLarge())
                .andExpect(header().string("Idempotency-Reject-Reason", "request_too_large"))
                .andExpect(jsonPath("$.code").value("IDEMPOTENCY_REQUEST_TOO_LARGE"));
    }

    private org.springframework.test.web.servlet.ResultActions send(String key, String body) throws Exception {
        return mockMvc.perform(post("/orders")
                .header(Idempotent.IDEMPOTENCY_KEY_HEADER, key)
                .contentType(MediaType.APPLICATION_JSON)
                .content(body));
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class TestApplication {

        @Bean(InMemoryIdempotencyStore.QUALIFIER)
        IdempotencyStore idempotencyStore() {
            return new InMemoryIdempotencyStore();
        }

        @Bean
        MessageSource messageSource() {
            var messages = new StaticMessageSource();
            messages.addMessage("error.idempotency-key-invalid.title", Locale.ENGLISH, "Bad idempotency key");
            return messages;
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

        @Idempotent(header = Idempotent.IDEMPOTENCY_KEY_HEADER, onStoreFailure = OnStoreFailure.CLOSED)
        @PostMapping("/orders-fail-closed")
        ResponseEntity<Map<String, Object>> createFailClosed(@RequestBody Map<String, Object> body) {
            return ResponseEntity.status(HttpStatus.CREATED).body(Map.of("ok", true));
        }
    }
}
