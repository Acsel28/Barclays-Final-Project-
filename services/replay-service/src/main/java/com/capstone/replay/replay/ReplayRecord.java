package com.capstone.replay.replay;

import java.time.Instant;

public record ReplayRecord(
        String replayId,
        String messageId,
        String originalTopic,
        String replayedBy,
        Instant replayedAt,
        int replayCount,
        int dlqPartitionAtReplay,
        long dlqOffsetAtReplay
) {}
