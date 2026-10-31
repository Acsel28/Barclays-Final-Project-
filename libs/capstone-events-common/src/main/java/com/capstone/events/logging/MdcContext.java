package com.capstone.events.logging;

import org.slf4j.MDC;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Small try-with-resources wrapper around SLF4J MDC.
 *
 * Consumer threads get correlationId/messageId from
 * {@link CorrelationIdRecordInterceptor}. This helper covers HTTP and producer
 * threads, where there is no record interceptor.
 */
public final class MdcContext implements AutoCloseable {

    private final List<String> keys;

    private MdcContext(List<String> keys) {
        this.keys = keys;
    }

    /** Puts every non-null entry; close() removes exactly those keys. */
    public static MdcContext open(Map<String, String> values) {
        List<String> keys = new ArrayList<>();
        values.forEach((key, value) -> {
            if (key != null && value != null) {
                MDC.put(key, value);
                keys.add(key);
            }
        });
        return new MdcContext(keys);
    }

    public static MdcContext of(String correlationId, String messageId) {
        Map<String, String> values = new LinkedHashMap<>();
        values.put("correlationId", correlationId);
        values.put("messageId", messageId);
        return open(values);
    }

    @Override
    public void close() {
        keys.forEach(MDC::remove);
    }
}
