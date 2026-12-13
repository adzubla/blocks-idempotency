package io.adzubla.blocks.idempotency.key;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class KeyFormatTest {

    @Test
    void describesAnInvalidKeyWithoutRepeatingIt() {
        assertThat(KeyFormat.describeInvalid("a".repeat(300), 255)).isEqualTo("key value invalid (length 300, the maximum is 255)");
        assertThat(KeyFormat.describeInvalid("x\nforged log line", 255)).startsWith("key value invalid (has characters other than")
                .doesNotContain("forged", "\n");
    }
}
