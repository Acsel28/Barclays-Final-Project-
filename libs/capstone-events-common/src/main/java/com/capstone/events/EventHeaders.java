package com.capstone.events;

/** Kafka header names. Frozen in docs/event-contract.md §3. */
public final class EventHeaders {
    // Every record
    public static final String MESSAGE_ID       = "messageId";
    public static final String CORRELATION_ID   = "correlationId";
    public static final String EVENT_TYPE       = "eventType";
    public static final String SCHEMA_VERSION   = "schemaVersion";
    public static final String STAGE            = "stage";
    public static final String CREATED_TS       = "createdTimestamp";

    // Simulate-timeout test flag (Phase 3 producer sets, consumer reads)
    public static final String SIMULATE_TIMEOUT = "simulateTimeout";

    // DLQ only
    public static final String RETRY_COUNT      = "retryCount";
    public static final String FIRST_FAILURE_TS = "firstFailureTs";
    public static final String ERROR_CLASS      = "errorClass";
    public static final String ERROR_MESSAGE    = "errorMessage";
    public static final String ERROR_TYPE       = "errorType"; // TRANSIENT | PERMANENT
    public static final String ORIGINAL_TOPIC     = "originalTopic";
    public static final String ORIGINAL_PARTITION = "originalPartition";
    public static final String ORIGINAL_OFFSET    = "originalOffset";
    public static final String FAILED_BY_SERVICE  = "failedByService";
    public static final String FAILED_STAGE       = "failedStage";

    // Replay only
    public static final String REPLAY_ID    = "replayId";
    public static final String REPLAY_COUNT = "replayCount";
    public static final String REPLAYED_BY  = "replayedBy";

    private EventHeaders() {}
}
