package com.barclays.trade.model;

import java.time.Instant;

/** Persistent claim state. Business-document writes require their own fencing coordination. */
public class IdempotencyRecord extends CouchDocument {
    public enum Status { IN_PROGRESS, COMPLETED, FAILED }

    private String documentType = "idempotency";
    private String messageId;
    private String stage;
    private Status status;
    private String ownerId;
    private Instant leaseExpiresAt;
    private long fencingToken;
    private long attemptCount;
    private String payloadHash;
    private Instant createdAt;
    private Instant updatedAt;
    private Instant completedAt;
    private String diagnostic;

    public String getDocumentType() { return documentType; }
    public String getMessageId() { return messageId; }
    public void setMessageId(String value) { messageId = value; }
    public String getStage() { return stage; }
    public void setStage(String value) { stage = value; }
    public Status getStatus() { return status; }
    public void setStatus(Status value) { status = value; }
    public String getOwnerId() { return ownerId; }
    public void setOwnerId(String value) { ownerId = value; }
    public Instant getLeaseExpiresAt() { return leaseExpiresAt; }
    public void setLeaseExpiresAt(Instant value) { leaseExpiresAt = value; }
    public long getFencingToken() { return fencingToken; }
    public void setFencingToken(long value) { fencingToken = value; }
    public long getAttemptCount() { return attemptCount; }
    public void setAttemptCount(long value) { attemptCount = value; }
    public String getPayloadHash() { return payloadHash; }
    public void setPayloadHash(String value) { payloadHash = value; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant value) { createdAt = value; }
    public Instant getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(Instant value) { updatedAt = value; }
    public Instant getCompletedAt() { return completedAt; }
    public void setCompletedAt(Instant value) { completedAt = value; }
    public String getDiagnostic() { return diagnostic; }
    public void setDiagnostic(String value) { diagnostic = value; }
}
