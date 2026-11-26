package com.capstone.events.model;

import java.time.Instant;

/** Proposed Phase-0 §4.5 work-item event. The team has not frozen this schema. */
public record WorkItemLinkedMessage(MessageHeader messageHeader, WorkItem workItem) {
    public record MessageHeader(String messageId, String correlationId, String schemaVersion,
                                Instant createdTimestamp) {}
    public record WorkItem(String workItemId, String exceptionId, String tradeId, Integer tradeVersion,
                           String ownerQueue, String priority, String status) {}
}
