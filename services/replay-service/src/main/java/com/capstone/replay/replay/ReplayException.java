package com.capstone.replay.replay;

public class ReplayException extends RuntimeException {

    private final ReplayDecision decision;
    private final String messageId;

    public ReplayException(ReplayDecision decision, String messageId) {
        super(decision.name() + ": " + messageId);
        this.decision = decision;
        this.messageId = messageId;
    }

    public ReplayDecision decision() { return decision; }

    public String messageId() { return messageId; }
}
