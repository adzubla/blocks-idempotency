package io.adzubla.blocks.idempotency.web;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.model.CachedResponse;
import io.adzubla.blocks.idempotency.model.EffectiveKey;
import io.adzubla.blocks.idempotency.store.EffectRolledBackException;
import io.adzubla.blocks.idempotency.store.InMemoryIdempotencyStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.PostMapping;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A redirect is a successful outcome (issue 073): POST, redirect, GET. Over a real servlet
 * container, because {@code sendRedirect} commits the response there. Also the one end-to-end
 * test of the shortest setup: a bare {@code @Idempotent} and a single store, with no
 * {@code idempotency.*} property set.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, classes = RedirectResponseEndToEndTest.TestApplication.class)
class RedirectResponseEndToEndTest {

    @LocalServerPort
    private int port;

    @Autowired
    private OrdersController controller;

    @Autowired
    private FailingCommitStore store;

    private final HttpClient client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build();

    @BeforeEach
    void reset() {
        controller.executions.set(0);
        store.failing = false;
    }

    @ParameterizedTest
    @ValueSource(strings = {"/orders-entity", "/orders-view"})
    void aRedirectIsReplayedWithoutRunningTheHandlerAgain(String path) throws Exception {
        HttpResponse<String> first = post(path, "redirect-1");
        HttpResponse<String> repeat = post(path, "redirect-1");

        assertThat(first.statusCode()).isBetween(300, 399);
        assertThat(first.headers().firstValue("Location")).hasValueSatisfying(location -> assertThat(location).endsWith("/orders/1"));
        assertThat(repeat.statusCode()).isEqualTo(first.statusCode());
        assertThat(repeat.headers().allValues("Location")).isEqualTo(first.headers().allValues("Location"));
        assertThat(repeat.headers().firstValue("Idempotency-Replayed")).contains("true");
        assertThat(controller.executions).hasValue(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"/orders-entity", "/orders-view"})
    void aRedirectIsNotSentWhenTheEffectCannotBeCommitted(String path) throws Exception {
        store.failing = true;

        HttpResponse<String> response = post(path, "redirect-2");

        assertThat(response.statusCode()).isEqualTo(500);
        assertThat(response.headers().firstValue("Location")).isEmpty();
    }

    @Test
    void aClientErrorStillReleasesTheKey() throws Exception {
        assertThat(post("/orders-declined", "declined-1").statusCode()).isEqualTo(402);
        assertThat(post("/orders-declined", "declined-1").statusCode()).isEqualTo(402);

        assertThat(controller.executions).hasValue(2);
    }

    @Test
    void aBareAnnotationRequiresTheDefaultHeader() throws Exception {
        HttpResponse<String> response = client.send(HttpRequest.newBuilder(uri("/orders-entity"))
                .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());

        assertThat(response.statusCode()).isEqualTo(400);
        assertThat(response.headers().firstValue("Idempotency-Reject-Reason")).contains("key_required");
    }

    @Test
    void aBareAnnotationDetectsACollision() throws Exception {
        post("/orders-entity", "collision-1", "{\"amount\":1}");

        HttpResponse<String> response = post("/orders-entity", "collision-1", "{\"amount\":2}");

        assertThat(response.statusCode()).isEqualTo(422);
        assertThat(controller.executions).hasValue(1);
    }

    private HttpResponse<String> post(String path, String key) throws IOException, InterruptedException {
        return post(path, key, "{}");
    }

    private HttpResponse<String> post(String path, String key, String body) throws IOException, InterruptedException {
        return client.send(HttpRequest.newBuilder(uri(path)).header("Idempotency-Key", key).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private URI uri(String path) {
        return URI.create("http://localhost:" + port + path);
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class TestApplication {

        @Bean
        FailingCommitStore idempotencyStore() {
            return new FailingCommitStore();
        }

        @Bean
        OrdersController ordersController() {
            return new OrdersController();
        }
    }

    static class FailingCommitStore extends InMemoryIdempotencyStore {

        private volatile boolean failing;

        @Override
        public void complete(EffectiveKey key, String fenceToken, CachedResponse response, Duration responseTtl) {
            if (failing) {
                release(key, fenceToken);
                throw new EffectRolledBackException("commit failed", new IllegalStateException("commit failed"));
            }
            super.complete(key, fenceToken, response, responseTtl);
        }
    }

    @Controller
    static class OrdersController {

        private final AtomicInteger executions = new AtomicInteger();

        @Idempotent
        @PostMapping("/orders-entity")
        ResponseEntity<Void> entity() {
            executions.incrementAndGet();
            return ResponseEntity.status(HttpStatus.SEE_OTHER).location(URI.create("/orders/1")).build();
        }

        /** {@code RedirectView} calls {@code HttpServletResponse.sendRedirect}. */
        @Idempotent
        @PostMapping("/orders-view")
        String view() {
            executions.incrementAndGet();
            return "redirect:/orders/1";
        }

        @Idempotent
        @PostMapping("/orders-declined")
        ResponseEntity<Void> declined() {
            executions.incrementAndGet();
            return ResponseEntity.status(HttpStatus.PAYMENT_REQUIRED).build();
        }
    }
}
