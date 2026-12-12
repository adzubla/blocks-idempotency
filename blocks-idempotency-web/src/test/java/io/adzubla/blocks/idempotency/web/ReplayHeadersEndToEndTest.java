package io.adzubla.blocks.idempotency.web;

import io.adzubla.blocks.idempotency.annotation.Idempotent;
import io.adzubla.blocks.idempotency.store.IdempotencyStore;
import io.adzubla.blocks.idempotency.store.InMemoryIdempotencyStore;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.servlet.http.HttpServletResponseWrapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

/**
 * A replay goes out on a response that filters and CORS processing have already
 * written to, as they did on the original one. Their headers must appear once,
 * with the current request's value (issue 070).
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.MOCK,
        classes = ReplayHeadersEndToEndTest.TestApplication.class,
        properties = "idempotency.default-store=" + InMemoryIdempotencyStore.QUALIFIER)
@AutoConfigureMockMvc
class ReplayHeadersEndToEndTest {

    private static final String ORIGIN_A = "https://a.example";
    private static final String ORIGIN_B = "https://b.example";

    @Autowired
    private MockMvc mockMvc;

    @Test
    void aCrossOriginReplayCarriesOneSetOfCorsHeadersForTheCurrentOrigin() throws Exception {
        send("cors-1", ORIGIN_A, "1");

        for (String origin : new String[] {ORIGIN_A, ORIGIN_B}) {
            MockHttpServletResponse replay = replay("cors-1", origin, "2");

            assertThat(replay.getHeaders("Access-Control-Allow-Origin")).containsExactly(origin);
            assertThat(replay.getHeaders("Access-Control-Allow-Credentials")).containsExactly("true");
        }
    }

    @Test
    void headersSetByAFilterAppearOnceWithTheCurrentValue() throws Exception {
        send("filter-1", ORIGIN_A, "1");

        MockHttpServletResponse replay = replay("filter-1", ORIGIN_A, "2");

        assertThat(replay.getHeaders("X-Before-Handler")).containsExactly("2");
        assertThat(replay.getHeaders("X-On-Status")).containsExactly("2");
        assertThat(replay.getHeaders("X-Trace-Id")).containsExactly("2");
    }

    @Test
    void theOriginalTraceIdIsNotReplayedWhenTheCurrentRequestHasNone() throws Exception {
        assertThat(send("trace-1", ORIGIN_A, "1").getHeader("X-Trace-Id")).isEqualTo("1");

        assertThat(replay("trace-1", ORIGIN_A, null).containsHeader("X-Trace-Id")).isFalse();
    }

    @Test
    void theHandlersOwnHeadersAreStillReplayedInFull() throws Exception {
        send("handler-1", ORIGIN_A, "1");

        MockHttpServletResponse replay = replay("handler-1", ORIGIN_A, "2");

        assertThat(replay.getHeaders("Location")).containsExactly("/orders/1");
        assertThat(replay.getHeaders("Link")).containsExactly("</orders/1>; rel=self", "</orders>; rel=up");
        assertThat(replay.getContentType()).isEqualTo(MediaType.APPLICATION_JSON_VALUE);
        assertThat(replay.getContentAsString()).isEqualTo("{\"ok\":true}");
    }

    private MockHttpServletResponse replay(String key, String origin, String requestId) throws Exception {
        MockHttpServletResponse response = send(key, origin, requestId);
        assertThat(response.getHeader("Idempotency-Replayed")).isEqualTo("true");
        return response;
    }

    private MockHttpServletResponse send(String key, String origin, String requestId) throws Exception {
        var request = post("/orders").header("Origin", origin).header(Idempotent.IDEMPOTENCY_KEY_HEADER, key)
                .contentType(MediaType.APPLICATION_JSON).content("{}");
        if (requestId != null) {
            request.header(RequestIdFilter.REQUEST_ID, requestId);
        }
        MockHttpServletResponse response = mockMvc.perform(request).andReturn().getResponse();
        assertThat(response.getStatus()).isEqualTo(201);
        return response;
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class TestApplication {

        @Bean(InMemoryIdempotencyStore.QUALIFIER)
        IdempotencyStore idempotencyStore() {
            return new InMemoryIdempotencyStore();
        }

        @Bean
        RequestIdFilter requestIdFilter() {
            return new RequestIdFilter();
        }

        @Bean
        OrdersController ordersController() {
            return new OrdersController();
        }
    }

    /** Sets one header before the handler, and others only once the status is known, as a tracing filter does. */
    static class RequestIdFilter extends OncePerRequestFilter {

        static final String REQUEST_ID = "X-Test-Request-Id";

        @Override
        protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
                throws ServletException, IOException {
            String id = request.getHeader(REQUEST_ID);
            if (id == null) {
                chain.doFilter(request, response);
                return;
            }
            response.setHeader("X-Before-Handler", id);
            chain.doFilter(request, new HttpServletResponseWrapper(response) {
                @Override
                public void setStatus(int status) {
                    setHeader("X-On-Status", id);
                    setHeader("X-Trace-Id", id);
                    super.setStatus(status);
                }
            });
        }
    }

    @RestController
    @CrossOrigin(origins = {ORIGIN_A, ORIGIN_B}, allowCredentials = "true")
    static class OrdersController {

        @Idempotent(header = Idempotent.IDEMPOTENCY_KEY_HEADER)
        @PostMapping("/orders")
        ResponseEntity<Map<String, Object>> create(@RequestBody Map<String, Object> body) {
            return ResponseEntity.status(201).header("Location", "/orders/1")
                    .header("Link", "</orders/1>; rel=self", "</orders>; rel=up").body(Map.of("ok", true));
        }
    }
}
