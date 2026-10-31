package com.capstone.events.idempotency;

/** Contract §6. M5 will provide a CouchDB-backed implementation later. */
public interface IdempotencyService {

    /**
     * @return false only when this (messageId, stage) is already COMPLETED.
     *         IN_PROGRESS/FAILED/absent all return true: Kafka is at-least-once
     *         and a crashed consumer must not cause redelivery to be dropped.
     *         Reprocessing is safe because outputs use deterministic IDs.
     */
    boolean tryAcquire(String messageId, String stage);

    void markCompleted(String messageId, String stage);

    /** Best-effort audit hook. Correctness must not depend on it succeeding. */
    void markFailed(String messageId, String stage);
}
