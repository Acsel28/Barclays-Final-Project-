package com.capstone.replay.audit;

import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.stream.Collectors;

@Repository
public class InMemoryReplayAuditRepository implements ReplayAuditRepository {

    private static final int MAX = 1000;

    private final ConcurrentLinkedDeque<ReplayAuditEvent> events = new ConcurrentLinkedDeque<>();

    @Override
    public void save(ReplayAuditEvent event) {
        events.addFirst(event);
        while (events.size() > MAX) {
            events.pollLast();
        }
    }

    @Override
    public List<ReplayAuditEvent> findRecent(int limit) {
        return events.stream().limit(limit).collect(Collectors.toList());
    }

    @Override
    public List<ReplayAuditEvent> findByMessageId(String messageId) {
        return events.stream()
                .filter(e -> e.messageId().equals(messageId))
                .collect(Collectors.toList());
    }
}
