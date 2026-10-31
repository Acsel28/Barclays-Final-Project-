package com.capstone.events.idempotency;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;

/**
 * MVP in-memory implementation. Replace with CouchDB-backed impl (M5) before
 * demonstrating replay robustness across process restarts. Documented as such
 * in the engineering report.
 */
public class InMemoryIdempotencyService implements IdempotencyService {

    private static final Duration STALE_IN_PROGRESS = Duration.ofMinutes(5);

    private record Entry(Status status, Instant updatedAt) {}
    private enum Status { IN_PROGRESS, COMPLETED, FAILED }

    private final ConcurrentHashMap<String, Entry> map = new ConcurrentHashMap<>();

    @Override
    public boolean tryAcquire(String messageId, String stage) {
        String key = key(messageId, stage);
        Instant now = Instant.now();
        Entry fresh = new Entry(Status.IN_PROGRESS, now);
        Entry existing = map.putIfAbsent(key, fresh);
        if (existing == null) {
            return true;
        }
        return switch (existing.status()) {
            case COMPLETED -> false;
            case FAILED -> map.replace(key, existing, fresh);
            case IN_PROGRESS -> existing.updatedAt().plus(STALE_IN_PROGRESS).isBefore(now)
                    && map.replace(key, existing, fresh);
        };
    }

    @Override
    public void markCompleted(String messageId, String stage) {
        map.put(key(messageId, stage), new Entry(Status.COMPLETED, Instant.now()));
    }

    @Override
    public void markFailed(String messageId, String stage) {
        map.put(key(messageId, stage), new Entry(Status.FAILED, Instant.now()));
    }

    private static String key(String messageId, String stage) { return stage + "::" + messageId; }
}
