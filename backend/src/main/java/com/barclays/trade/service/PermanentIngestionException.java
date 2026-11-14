package com.barclays.trade.service;

public class PermanentIngestionException extends RuntimeException {
    public PermanentIngestionException(String message) { super(message); }
    public PermanentIngestionException(String message, Throwable cause) { super(message, cause); }
}
