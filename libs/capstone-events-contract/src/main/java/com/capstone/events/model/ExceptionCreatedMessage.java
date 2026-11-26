package com.capstone.events.model;

import java.time.Instant;

/** Phase-0 §4.4 proposed M4 exception.created body; fields follow the example verbatim. */
public record ExceptionCreatedMessage(
        MessageHeader messageHeader,
        ExceptionDetails exception
) {
    public record MessageHeader(String messageId, String correlationId, String schemaVersion,
                                Instant createdTimestamp) {}
    public record ExceptionDetails(String exceptionId, String tradeId, Integer tradeVersion,
                                   String category, String reasonCode, String details,
                                   String sourceStage, Instant detectedAt) {}
}
