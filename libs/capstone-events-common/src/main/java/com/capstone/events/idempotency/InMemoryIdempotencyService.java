package com.capstone.events.idempotency;

import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * MVP in-memory implementation. Replace with CouchDB-backed impl (M5) before
 * demonstrating replay robustness across process restarts. Documented as such
 * in the engineering report.
 *
 * Contract §6: only COMPLETED blocks a message. IN_PROGRESS is informational,
 * not a lock; a crashed consumer must not cause Kafka's redelivery to be
 * silently dropped.
 */
public class InMemoryIdempotencyService implements IdempotencyService {

    private record Entry(Status status, Instant updatedAt) {}
    private enum Status { IN_PROGRESS, COMPLETED, FAILED }

    private final ConcurrentHashMap<String, Entry> map = new ConcurrentHashMap<>();

    @Override
    public boolean tryAcquire(String messageId, String stage) {
        String key = key(messageId, stage);
        Instant now = Instant.now();
        AtomicBoolean acquired = new AtomicBoolean(false);
        map.compute(key, (k, existing) -> {
            if (existing != null && existing.status() == Status.COMPLETED) {
                return existing;
            }
            acquired.set(true);
            return new Entry(Status.IN_PROGRESS, now);
        });
        return acquired.get();
    }

    @Override
    public void markCompleted(String messageId, String stage) {
        map.put(key(messageId, stage), new Entry(Status.COMPLETED, Instant.now()));
    }

    @Override
    public void markFailed(String messageId, String stage) {
        map.put(key(messageId, stage), new Entry(Status.FAILED, Instant.now()));
    }

    /** Harness/demo helper: forget all idempotency state without a restart. */
    public void reset() {
        map.clear();
    }

    private static String key(String messageId, String stage) { return stage + "::" + messageId; }
}
