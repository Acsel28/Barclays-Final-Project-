package com.capstone.events.error;

/** Throw this from a listener for non-retryable failures (bad payload, missing tradeId). Goes straight to DLQ. */
public class PermanentProcessingException extends RuntimeException {
    public PermanentProcessingException(String message) { super(message); }
    public PermanentProcessingException(String message, Throwable cause) { super(message, cause); }
}
