package com.barclays.trade.service;

public class PermanentIngestionException extends RuntimeException {
    private final String failedStage;

    public PermanentIngestionException(String message) {
        this(message, null, com.capstone.events.Stages.INGESTION);
    }
    public PermanentIngestionException(String message, Throwable cause) {
        this(message, cause, com.capstone.events.Stages.INGESTION);
    }
    public PermanentIngestionException(String message, String failedStage) {
        this(message, null, failedStage);
    }
    public PermanentIngestionException(String message, Throwable cause, String failedStage) {
        super(message, cause);
        this.failedStage = failedStage;
    }

    public String failedStage() { return failedStage; }
}
