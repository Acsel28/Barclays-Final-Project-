package com.barclays.trade.service;

public class TransientIngestionException extends RuntimeException {
    private final String failedStage;

    public TransientIngestionException(String message) {
        this(message, null, com.capstone.events.Stages.INGESTION);
    }
    public TransientIngestionException(String message, Throwable cause) {
        this(message, cause, com.capstone.events.Stages.INGESTION);
    }
    public TransientIngestionException(String message, String failedStage) {
        this(message, null, failedStage);
    }
    public TransientIngestionException(String message, Throwable cause, String failedStage) {
        super(message, cause);
        this.failedStage = failedStage;
    }

    public String failedStage() { return failedStage; }
}
