package com.capstone.replay.replay;

import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class ReplayHistory {

    private final Map<String, ReplayRecord> latestByMessageId = new ConcurrentHashMap<>();

    public void record(ReplayRecord record) {
        latestByMessageId.put(record.messageId(), record);
    }

    public Optional<ReplayRecord> last(String messageId) {
        return Optional.ofNullable(latestByMessageId.get(messageId));
    }
}
