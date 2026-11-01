package com.barclays.trade.model;

import com.barclays.trade.enums.Priority;
import java.time.Instant;

public class WorkItem extends CouchDocument {
    private String documentType = "workitems";
    private String workItemId;
    private String exceptionId;
    private String tradeId;
    private String title;
    private String ownerQueue;
    private Priority priority;
    private String status = "OPEN";
    private Instant createdAt;

    public String getDocumentType() { return documentType; }
    public String getWorkItemId() { return workItemId; }
    public void setWorkItemId(String workItemId) { this.workItemId = workItemId; }
    public String getExceptionId() { return exceptionId; }
    public void setExceptionId(String exceptionId) { this.exceptionId = exceptionId; }
    public String getTradeId() { return tradeId; }
    public void setTradeId(String tradeId) { this.tradeId = tradeId; }
    public String getTitle() { return title; }
    public void setTitle(String title) { this.title = title; }
    public String getOwnerQueue() { return ownerQueue; }
    public void setOwnerQueue(String ownerQueue) { this.ownerQueue = ownerQueue; }
    public Priority getPriority() { return priority; }
    public void setPriority(Priority priority) { this.priority = priority; }
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
}
