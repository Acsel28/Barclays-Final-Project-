package com.capstone.events.logging;

import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class MdcContextTest {

    @Test
    void putsAndRemovesFields() {
        try (MdcContext ignored = MdcContext.open(
                Map.of("correlationId", "CORR-1", "messageId", "MSG-1"))) {
            assertEquals("CORR-1", MDC.get("correlationId"));
            assertEquals("MSG-1", MDC.get("messageId"));
        }
        assertNull(MDC.get("correlationId"));
        assertNull(MDC.get("messageId"));
    }

    @Test
    void skipsNullValuesAndLeavesUnrelatedKeys() {
        MDC.put("keep", "yes");
        try (MdcContext ignored = MdcContext.of(null, "MSG-2")) {
            assertEquals("MSG-2", MDC.get("messageId"));
            assertNull(MDC.get("correlationId"));
            assertEquals("yes", MDC.get("keep"));
        }
        assertNull(MDC.get("messageId"));
        assertEquals("yes", MDC.get("keep"));
        MDC.remove("keep");
    }
}
