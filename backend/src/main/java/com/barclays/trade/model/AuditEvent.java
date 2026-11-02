package com.barclays.trade.model;

import java.time.Instant;

public class AuditEvent extends CouchDocument {
    private String documentType = "audit";
    private String auditId;
    private String tradeId;
    private String action;
    private String details;
    private String performedBy = "SYSTEM";
    private Instant timestamp;

    public String getDocumentType() { return documentType; }
    public String getAuditId() { return auditId; }
    public void setAuditId(String auditId) { this.auditId = auditId; }
    public String getTradeId() { return tradeId; }
    public void setTradeId(String tradeId) { this.tradeId = tradeId; }
    public String getAction() { return action; }
    public void setAction(String action) { this.action = action; }
    public String getDetails() { return details; }
    public void setDetails(String details) { this.details = details; }
    public String getPerformedBy() { return performedBy; }
    public void setPerformedBy(String performedBy) { this.performedBy = performedBy; }
    public Instant getTimestamp() { return timestamp; }
    public void setTimestamp(Instant timestamp) { this.timestamp = timestamp; }
    private String entityId;
    private String entityType;
    private java.util.Map<String, Object> before;
    private java.util.Map<String, Object> after;
    public String getEntityId() { return entityId; }
    public void setEntityId(String value) { this.entityId = value; }
    public String getEntityType() { return entityType; }
    public void setEntityType(String value) { this.entityType = value; }
    public java.util.Map<String, Object> getBefore() { return before; }
    public void setBefore(java.util.Map<String, Object> value) { this.before = value; }
    public java.util.Map<String, Object> getAfter() { return after; }
    public void setAfter(java.util.Map<String, Object> value) { this.after = value; }
}
