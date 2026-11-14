package com.capstone.events.model;

import java.time.Instant;

/** Proposed Phase-0 §4.5 classification event. The team has not frozen this schema. */
public record ExceptionClassifiedMessage(MessageHeader messageHeader, Classification classification) {
    public record MessageHeader(String messageId, String correlationId, String schemaVersion,
                                Instant createdTimestamp) {}
    public record Classification(String exceptionId, String tradeId, Integer tradeVersion,
                                 String category, String reasonCode, String reason, String details,
                                 String ownerQueue, String action, String priority) {}
}
