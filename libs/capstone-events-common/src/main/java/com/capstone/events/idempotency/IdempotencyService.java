package com.capstone.events.idempotency;

/** Contract §6. M5 will provide a CouchDB-backed implementation later. */
public interface IdempotencyService {

    /**
     * @return true if this (messageId, stage) should be processed now,
     *         false if it is a duplicate (COMPLETED or fresh IN_PROGRESS).
     */
    boolean tryAcquire(String messageId, String stage);

    void markCompleted(String messageId, String stage);

    /** MUST be called BEFORE rethrowing an exception from the listener. */
    void markFailed(String messageId, String stage);
}
