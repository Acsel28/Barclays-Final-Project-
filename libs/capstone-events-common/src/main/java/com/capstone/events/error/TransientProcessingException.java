package com.capstone.events.error;

/** Throw this from a listener for retryable failures (timeout, CouchDB 5xx, network). */
public class TransientProcessingException extends RuntimeException {
    public TransientProcessingException(String message) { super(message); }
    public TransientProcessingException(String message, Throwable cause) { super(message, cause); }
}
