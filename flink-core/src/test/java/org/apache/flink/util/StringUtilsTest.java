package org.apache.flink.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;

class StringUtilsTest {

    @Test
    void safeTrimHandlesNull() {
        assertNull(StringUtils.safeTrim(null));
    }

    @Test
    void safeTrimTrimsInput() {
        assertEquals("ok", StringUtils.safeTrim("  ok  "));
    }
}
