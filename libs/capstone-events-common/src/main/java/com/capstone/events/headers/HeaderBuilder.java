package com.capstone.events.headers;

import com.capstone.events.EventHeaders;
import com.capstone.events.model.MessageHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.nio.charset.StandardCharsets;

/** Builds the Kafka headers for an outgoing record from a MessageHeader. */
public final class HeaderBuilder {

    private HeaderBuilder() {}

    public static org.apache.kafka.common.header.Headers from(MessageHeader h) {
        RecordHeaders headers = new RecordHeaders();
        put(headers, EventHeaders.MESSAGE_ID, h.messageId());
        put(headers, EventHeaders.CORRELATION_ID, h.correlationId());
        put(headers, EventHeaders.EVENT_TYPE, h.eventType() == null ? null : h.eventType().name());
        put(headers, EventHeaders.SCHEMA_VERSION, h.schemaVersion());
        put(headers, EventHeaders.CREATED_TS, h.createdTimestamp() == null ? null : h.createdTimestamp().toString());
        return headers;
    }

    public static void put(org.apache.kafka.common.header.Headers headers, String key, String value) {
        if (value == null) return;
        headers.add(key, value.getBytes(StandardCharsets.UTF_8));
    }

    public static String get(org.apache.kafka.common.header.Headers headers, String key) {
        var h = headers.lastHeader(key);
        if (h == null) return null;
        return new String(h.value(), StandardCharsets.UTF_8);
    }
}
