package com.capstone.events.model;

import java.time.Instant;

/** Phase-0 §4.3 confirmation.generated body. */
public record ConfirmationGeneratedMessage(
        MessageHeader messageHeader,
        Confirmation confirmation
) {
    public record MessageHeader(String messageId, String correlationId, String schemaVersion,
                                Instant createdTimestamp) {}
    public record Confirmation(String confirmationId, String tradeId, String templateId,
                               String format, String status) {}
}
