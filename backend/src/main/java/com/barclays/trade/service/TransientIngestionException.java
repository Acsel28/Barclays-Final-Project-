package com.barclays.trade.service;

public class TransientIngestionException extends RuntimeException {
    public TransientIngestionException(String message) { super(message); }
    public TransientIngestionException(String message, Throwable cause) { super(message, cause); }
}
