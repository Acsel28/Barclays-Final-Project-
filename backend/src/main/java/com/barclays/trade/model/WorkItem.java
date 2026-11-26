package com.barclays.trade.model;

import com.barclays.trade.enums.Priority;
import java.time.Instant;
import com.fasterxml.jackson.annotation.JsonInclude;

public class WorkItem extends CouchDocument {
    public record Comment(String commentId, String author, String content, Instant timestamp) {}
    private String documentType = "workitems";
    private String workItemId;
    private String exceptionId;
    private String tradeId;
    private String title;
    private String ownerQueue;
    private Priority priority;
    private String status = "OPEN";
    private Long linkingFencingToken;
    private String linkingPayloadHash;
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
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Long getLinkingFencingToken() { return linkingFencingToken; }
    public void setLinkingFencingToken(Long value) { linkingFencingToken = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String getLinkingPayloadHash() { return linkingPayloadHash; }
    public void setLinkingPayloadHash(String value) { linkingPayloadHash = value; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
    private Instant updatedAt;
    private Instant resolvedAt;
    private Instant dueDate;
    private String assignedTo;
    private String resolution;
    private java.util.List<Comment> comments;
    public Instant getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(Instant value) { this.updatedAt = value; }
    public Instant getResolvedAt() { return resolvedAt; }
    public void setResolvedAt(Instant value) { this.resolvedAt = value; }
    public Instant getDueDate() { return dueDate; }
    public void setDueDate(Instant value) { this.dueDate = value; }
    public String getAssignedTo() { return assignedTo; }
    public void setAssignedTo(String value) { this.assignedTo = value; }
    public String getResolution() { return resolution; }
    public void setResolution(String value) { this.resolution = value; }
    public java.util.List<Comment> getComments() { return comments; }
    public void setComments(java.util.List<Comment> value) { this.comments = value; }
}
