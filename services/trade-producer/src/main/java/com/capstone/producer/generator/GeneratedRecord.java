package com.capstone.producer.generator;

import com.capstone.events.EventType;

import java.time.Instant;

/**
 * One record as it will be produced: Kafka key + headers + payload + our bookkeeping.
 * `key` is tradeId normally; for MALFORMED it falls back to messageId (correction #6).
 */
public record GeneratedRecord(
        String tradeId,          // may be null if payload has no tradeId
        String messageId,
        String correlationId,
        EventType eventType,
        Instant createdTimestamp,
        String payloadJson,      // the actual bytes that go to Kafka (String)
        boolean simulateTimeout,
        Scenario scenario
) {
    public String kafkaKey() {
        return scenario == Scenario.MALFORMED ? messageId : tradeId;
    }
}
