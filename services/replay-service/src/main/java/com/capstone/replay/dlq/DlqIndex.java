package com.capstone.replay.dlq;

import org.springframework.stereotype.Component;

import java.util.Comparator;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;

/**
 * In-memory index of deadletter.trade, keyed by messageId.
 *
 * For each messageId we track ALL entries, ordered by the DLQ record's Kafka
 * timestamp (not by consumption order, which is not stable across partitions).
 * A new entry after a replay means the republished message failed again and is
 * replayable again.
 *
 * Kafka offsets are per-partition, so identity is (dlqPartition, dlqOffset).
 * A messageId normally stays in one DLQ partition (the key is preserved), but a
 * key change can move it; the replay decision treats a partition change as a
 * fresh entry.
 */
@Component
public class DlqIndex {

    private final Map<String, ConcurrentLinkedDeque<DlqEntry>> byMessageId = new ConcurrentHashMap<>();

    public void add(DlqEntry entry) {
        ConcurrentLinkedDeque<DlqEntry> list =
                byMessageId.computeIfAbsent(entry.messageId(), k -> new ConcurrentLinkedDeque<>());
        synchronized (list) {
            boolean seen = list.stream().anyMatch(e ->
                    e.dlqPartition() == entry.dlqPartition()
                            && e.dlqOffset() == entry.dlqOffset());
            if (seen) {
                return; // re-read after a rebalance; same DLQ record
            }
            list.addLast(entry);
        }
    }

    /** Latest DLQ entry for a messageId, or empty if never DLQ'd. */
    public Optional<DlqEntry> latest(String messageId) {
        Deque<DlqEntry> list = byMessageId.get(messageId);
        if (list == null || list.isEmpty()) {
            return Optional.empty();
        }
        return list.stream().max(Comparator
                .comparing(DlqEntry::observedAt)
                .thenComparingInt(DlqEntry::dlqPartition)
                .thenComparingLong(DlqEntry::dlqOffset));
    }

    /** All entries, newest first — for the list endpoint. */
    public List<DlqEntry> recent(int limit) {
        return recent(0, limit, null);
    }

    public List<DlqEntry> recent(int page, int size, String errorType) {
        return byMessageId.values().stream()
                .flatMap(Deque::stream)
                .filter(e -> errorType == null || errorType.isBlank()
                        || (e.errorType() != null && errorType.equalsIgnoreCase(e.errorType())))
                .sorted(Comparator.comparing(DlqEntry::observedAt)
                        .thenComparingInt(DlqEntry::dlqPartition)
                        .thenComparingLong(DlqEntry::dlqOffset)
                        .reversed())
                .skip((long) page * size)
                .limit(size)
                .toList();
    }

    public List<DlqEntry> latestEntries() {
        return byMessageId.keySet().stream().map(this::latest)
                .flatMap(Optional::stream)
                .sorted(Comparator.comparing(DlqEntry::observedAt).reversed()).toList();
    }

    public int size() {
        return byMessageId.values().stream().mapToInt(Deque::size).sum();
    }
}
