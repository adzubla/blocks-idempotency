package io.adzubla.blocks.idempotency.response;

import io.adzubla.blocks.idempotency.model.CachedResponse;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletResponse;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ResponseReplayerTest {

    private static final String REPLAYED = "Idempotency-Replayed";

    private final MockHttpServletResponse response = new MockHttpServletResponse();

    @Test
    void aStoredHeaderIsReplayedWithAllItsValues() throws Exception {
        replay(Map.of("Link", List.of("</orders/1>; rel=self", "</orders>; rel=up")));

        assertThat(response.getHeaders("Link")).containsExactly("</orders/1>; rel=self", "</orders>; rel=up");
        assertThat(response.getHeader(REPLAYED)).isEqualTo("true");
    }

    @Test
    void aHeaderAlreadyOnTheResponseWinsOverTheStoredOneWhateverItsCase() throws Exception {
        response.setHeader("X-Request-Id", "current");

        replay(Map.of("x-request-id", List.of("original")));

        assertThat(response.getHeaders("X-Request-Id")).containsExactly("current");
    }

    @Test
    void aRecordStoredWithAHeaderThatIsNowOnTheDenylistReplaysWithoutIt() throws Exception {
        replay(Map.of("x-internal", List.of("original"), "Set-Cookie", List.of("a=b"), "Location", List.of("/orders/1")),
                "X-Internal");

        assertThat(response.containsHeader("X-Internal")).isFalse();
        assertThat(response.containsHeader("Set-Cookie")).isFalse();
        assertThat(response.getHeader("Location")).isEqualTo("/orders/1");
    }

    private void replay(Map<String, List<String>> headers, String... denylist) throws Exception {
        ResponseReplayer.replay(response, new CachedResponse(201, headers, null), REPLAYED, denylist);
    }
}
