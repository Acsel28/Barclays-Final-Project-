package com.capstone.events.idempotency;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InMemoryIdempotencyServiceTest {

    private final InMemoryIdempotencyService svc = new InMemoryIdempotencyService();

    @Test
    void inProgressDoesNotBlockRetry() {
        assertTrue(svc.tryAcquire("MSG-1", "INGESTION"));
        assertTrue(svc.tryAcquire("MSG-1", "INGESTION"));
    }

    @Test
    void completedBlocks() {
        assertTrue(svc.tryAcquire("MSG-2", "INGESTION"));
        svc.markCompleted("MSG-2", "INGESTION");
        assertFalse(svc.tryAcquire("MSG-2", "INGESTION"));
    }

    @Test
    void failedAllowsRetry() {
        assertTrue(svc.tryAcquire("MSG-3", "INGESTION"));
        svc.markFailed("MSG-3", "INGESTION");
        assertTrue(svc.tryAcquire("MSG-3", "INGESTION"));
    }

    @Test
    void resetClearsCompletedState() {
        assertTrue(svc.tryAcquire("MSG-5", "INGESTION"));
        svc.markCompleted("MSG-5", "INGESTION");
        assertFalse(svc.tryAcquire("MSG-5", "INGESTION"));
        svc.reset();
        assertTrue(svc.tryAcquire("MSG-5", "INGESTION"));
    }

    @Test
    void stageIsPartOfTheKey() {
        assertTrue(svc.tryAcquire("MSG-4", "INGESTION"));
        svc.markCompleted("MSG-4", "INGESTION");
        assertTrue(svc.tryAcquire("MSG-4", "ENRICHMENT"));
    }
}
