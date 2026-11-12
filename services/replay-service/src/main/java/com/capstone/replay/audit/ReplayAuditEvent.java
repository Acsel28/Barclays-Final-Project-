package com.capstone.replay.audit;

import java.time.Instant;

public record ReplayAuditEvent(
        String replayId,
        String messageId,
        String eventType,          // REPLAY_REQUESTED | REPLAY_PUBLISHED | REPLAY_REJECTED
        String originalTopic,
        String replayedBy,
        Instant timestamp,
        String rejectionReason,    // nullable
        int replayCount
) {}
