package io.adzubla.blocks.idempotency.web;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.model.CachedResponse;
import io.adzubla.blocks.idempotency.model.EffectiveKey;
import io.adzubla.blocks.idempotency.store.EffectRolledBackException;
import io.adzubla.blocks.idempotency.store.InMemoryIdempotencyStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.HandlerExceptionResolver;
import org.springframework.web.servlet.ModelAndView;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

/**
 * A store that commits the effect itself can fail after the handler has returned its
 * 2xx. The cause then goes to the application's exception resolvers, as if the handler
 * had thrown it (ADR 0009).
 */
@ExtendWith(OutputCaptureExtension.class)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.MOCK,
        classes = CommitFailureEndToEndTest.TestApplication.class,
        properties = "idempotency.default-store=" + InMemoryIdempotencyStore.QUALIFIER)
@AutoConfigureMockMvc
class CommitFailureEndToEndTest {

    private static final String ORIGIN = "https://shop.example";

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private FailingCommitStore store;

    @Autowired
    private OrdersController controller;

    @BeforeEach
    void reset() {
        controller.executions.set(0);
        store.failure = null;
    }

    @Test
    void theApplicationsAdviceAnswersTheCause(CapturedOutput output) throws Exception {
        MockHttpServletResponse response = sendFailingWith(new ConflictException(), "advice-1");

        assertThat(response.getStatus()).isEqualTo(409);
        assertThat(response.getContentType()).isEqualTo(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        assertThat(response.getContentAsString()).contains("\"code\":\"DUPLICATE_VALUE\"").doesNotContain("created");
        assertThat(response.getContentLength()).isEqualTo(response.getContentAsByteArray().length);
        // The database's whole message, on one line: the value that broke the constraint is needed to troubleshoot.
        assertThat(interceptorLog(output)).contains(" WARN ",
                "constraint \"uq_email\" Detail: Key (email)=(ana@example.com) already exists.").doesNotContain(" ERROR ");
        // An ordinary outcome: no stack trace.
        assertThat(output).doesNotContain("\tat " + CommitFailureEndToEndTest.class.getName());
    }

    @Test
    void onlyHeadersSetBeforeTheHandlerSurvive() throws Exception {
        MockHttpServletResponse response = sendFailingWith(new ConflictException(), "headers-1");

        assertThat(response.getHeaders("Access-Control-Allow-Origin")).containsExactly(ORIGIN);
        assertThat(response.getHeaders("Vary")).doesNotHaveDuplicates().contains("Origin");
        assertThat(response.getHeaderNames()).doesNotContain("Location", "X-Order-Id", "Set-Cookie");
    }

    @Test
    void aResolverBeanOfTheApplicationIsConsultedToo() throws Exception {
        assertThat(sendFailingWith(new ResolverBeanException(), "resolver-1").getStatus()).isEqualTo(418);
    }

    @Test
    void a2xxFromTheAdviceIsHonouredButNotCached() throws Exception {
        MockHttpServletResponse response = sendFailingWith(new AlreadyExistsException(), "ok-1");
        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(response.getContentAsString()).isEqualTo("already exists");

        assertExecutesAgain("ok-1");
    }

    @Test
    void aRetryAfterAFailedCommitExecutesAgain() throws Exception {
        sendFailingWith(new ConflictException(), "retry-1");

        assertExecutesAgain("retry-1");
    }

    @ParameterizedTest
    @ValueSource(classes = {UnhandledException.class, ViewException.class, BrokenResolverException.class})
    void whenNothingAnswersTheCauseItIsABare500(Class<? extends RuntimeException> cause, CapturedOutput output) throws Exception {
        MockHttpServletResponse response = sendFailingWith(cause.getDeclaredConstructor().newInstance(), cause.getSimpleName());

        assertThat(response.getStatus()).isEqualTo(500);
        assertThat(response.getContentAsString()).isEmpty();
        assertThat(response.getHeaderNames()).doesNotContain("Location", "X-Order-Id", "X-From-Resolver");
        assertThat(interceptorLog(output)).contains(" ERROR ");
        assertThat(output.getAll().split("Caused by: " + Pattern.quote(cause.getName()), -1)).as("cause logged once").hasSize(2);
    }

    private void assertExecutesAgain(String key) throws Exception {
        store.failure = null;
        MockHttpServletResponse retry = send(key);
        assertThat(retry.getStatus()).isEqualTo(201);
        assertThat(retry.containsHeader("Idempotency-Replayed")).isFalse();
        assertThat(controller.executions).hasValue(2);
    }

    /** The "effect rolled back" lines; test output also has other loggers' WARNs. */
    private static String interceptorLog(CapturedOutput output) {
        return String.join("\n", output.getAll().lines().filter(line -> line.contains("effect rolled back at commit")).toList());
    }

    private MockHttpServletResponse sendFailingWith(RuntimeException cause, String key) throws Exception {
        store.failure = cause;
        return send(key);
    }

    private MockHttpServletResponse send(String key) throws Exception {
        return mockMvc.perform(post("/orders").header("Origin", ORIGIN).header(Idempotent.IDEMPOTENCY_KEY_HEADER, key)
                .contentType(MediaType.APPLICATION_JSON).content("{}")).andReturn().getResponse();
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class TestApplication {

        @Bean(InMemoryIdempotencyStore.QUALIFIER)
        FailingCommitStore idempotencyStore() {
            return new FailingCommitStore();
        }

        @Bean
        OrdersController ordersController() {
            return new OrdersController();
        }

        @Bean
        Advice advice() {
            return new Advice();
        }

        @Bean
        HandlerExceptionResolver applicationResolver() {
            return (request, response, handler, ex) -> {
                if (ex instanceof ResolverBeanException) {
                    response.setStatus(418);
                    return new ModelAndView();
                }
                if (ex instanceof ViewException) {
                    return new ModelAndView("error-page");
                }
                if (ex instanceof BrokenResolverException) {
                    try {
                        response.setHeader("X-From-Resolver", "partial");
                        response.getWriter().write("partial");
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                    throw new IllegalStateException("resolver failed");
                }
                return null;
            };
        }
    }

    /** Behaves like a store whose transaction fails to commit: reservation gone, effect rolled back. */
    static class FailingCommitStore extends InMemoryIdempotencyStore {

        private volatile RuntimeException failure;

        @Override
        public void complete(EffectiveKey key, String fenceToken, CachedResponse response, Duration responseTtl) {
            if (failure != null) {
                release(key, fenceToken);
                throw new EffectRolledBackException("commit failed", failure);
            }
            super.complete(key, fenceToken, response, responseTtl);
        }
    }

    @RestController
    @CrossOrigin(origins = ORIGIN)
    static class OrdersController {

        private final AtomicInteger executions = new AtomicInteger();

        @Idempotent(header = Idempotent.IDEMPOTENCY_KEY_HEADER)
        @PostMapping("/orders")
        ResponseEntity<Map<String, Object>> create(@RequestBody Map<String, Object> body) {
            executions.incrementAndGet();
            return ResponseEntity.status(HttpStatus.CREATED).header("Location", "/orders/1").header("X-Order-Id", "1")
                    .header("Set-Cookie", "last-order=1").body(Map.of("created", "a body longer than the error's, to expose a stale length",
                            "padding", "x".repeat(500)));
        }
    }

    @RestControllerAdvice
    static class Advice {

        @ExceptionHandler(ConflictException.class)
        ProblemDetail conflict(ConflictException ex) {
            ProblemDetail problem = ProblemDetail.forStatus(HttpStatus.CONFLICT);
            problem.setProperty("code", "DUPLICATE_VALUE");
            return problem;
        }

        @ExceptionHandler(AlreadyExistsException.class)
        ResponseEntity<String> alreadyExists(AlreadyExistsException ex) {
            return ResponseEntity.ok("already exists");
        }
    }

    /** Wraps a message such as Postgres gives: the constraint, then the row's values on a line of their own. */
    static class ConflictException extends RuntimeException {

        ConflictException() {
            super("could not commit", new IllegalStateException("duplicate key value violates unique constraint \"uq_email\"\n"
                    + "  Detail: Key (email)=(ana@example.com) already exists."));
        }
    }

    static class AlreadyExistsException extends RuntimeException { }

    static class ResolverBeanException extends RuntimeException { }

    static class ViewException extends RuntimeException { }

    static class BrokenResolverException extends RuntimeException { }

    static class UnhandledException extends RuntimeException { }
}
