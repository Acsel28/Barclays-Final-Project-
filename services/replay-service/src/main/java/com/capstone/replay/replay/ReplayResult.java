package com.capstone.replay.replay;

public record ReplayResult(
        String replayId,
        String messageId,
        String originalTopic,
        int replayCount
) {}
