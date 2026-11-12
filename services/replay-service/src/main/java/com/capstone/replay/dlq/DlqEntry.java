package com.capstone.replay.dlq;

import java.time.Instant;
import java.util.Map;

/** One DLQ record as observed by the replay service. */
public record DlqEntry(
        String messageId,
        String key,
        String payload,
        String originalTopic,
        int originalPartition,
        long originalOffset,
        String failedStage,
        String failedByService,
        String errorType,          // TRANSIENT | PERMANENT
        String errorClass,
        String errorMessage,
        int retryCount,
        Instant firstFailureTs,
        int dlqPartition,          // partition within deadletter.trade
        long dlqOffset,            // offset within that partition — freshness signal
        Instant observedAt,
        Map<String, String> allHeaders
) {}
