package com.capstone.events.model;

import java.time.Instant;

/** Proposed Phase-0 §4.5 side event. The team has not frozen this schema. */
public record ManualReviewRequiredMessage(MessageHeader messageHeader, ManualReview manualReview) {
    public record MessageHeader(String messageId, String correlationId, String schemaVersion,
                                Instant createdTimestamp) {}
    public record ManualReview(String manualReviewId, String exceptionId, String tradeId,
                               Integer tradeVersion, String category, String reason, String workItemId) {}
}
