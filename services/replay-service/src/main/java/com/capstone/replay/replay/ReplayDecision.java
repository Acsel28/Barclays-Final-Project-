package com.capstone.replay.replay;

public enum ReplayDecision {
    REPLAYABLE,
    NOT_FOUND,          // 404
    NOT_REPLAYABLE,     // 422 (PERMANENT)
    MAX_REPLAYS,        // 429
    IN_FLIGHT,          // 409
    ALREADY_SUCCEEDED   // 409
}
