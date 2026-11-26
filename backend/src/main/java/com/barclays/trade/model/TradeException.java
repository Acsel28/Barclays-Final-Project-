package com.barclays.trade.model;

import com.barclays.trade.enums.ExceptionCategory;
import com.barclays.trade.enums.ExceptionStatus;
import com.barclays.trade.enums.Priority;
import java.time.Instant;
import java.util.List;
import com.fasterxml.jackson.annotation.JsonInclude;

public class TradeException extends CouchDocument {
    private String documentType = "exceptions";
    private String exceptionId;
    private String tradeId;
    private Integer tradeVersion;
    private Long fencingToken;
    private String payloadHash;
    private Long classificationFencingToken;
    private String classificationPayloadHash;
    private String sourceReasonCode;
    private String sourceDetails;
    private String workItemId;
    private Long workItemFencingToken;
    private String workItemPayloadHash;
    private ExceptionCategory category;
    private String subCategory;
    private String description;
    private List<String> evidence;
    private String ownerQueue;
    private String recommendedAction;
    private Priority priority;
    private ExceptionStatus status = ExceptionStatus.OPEN;
    private Instant createdAt;

    public String getDocumentType() { return documentType; }
    public String getExceptionId() { return exceptionId; }
    public void setExceptionId(String exceptionId) { this.exceptionId = exceptionId; }
    public String getTradeId() { return tradeId; }
    public void setTradeId(String tradeId) { this.tradeId = tradeId; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Integer getTradeVersion() { return tradeVersion; }
    public void setTradeVersion(Integer value) { tradeVersion = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Long getFencingToken() { return fencingToken; }
    public void setFencingToken(Long value) { fencingToken = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String getPayloadHash() { return payloadHash; }
    public void setPayloadHash(String value) { payloadHash = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Long getClassificationFencingToken() { return classificationFencingToken; }
    public void setClassificationFencingToken(Long value) { classificationFencingToken = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String getClassificationPayloadHash() { return classificationPayloadHash; }
    public void setClassificationPayloadHash(String value) { classificationPayloadHash = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String getSourceReasonCode() { return sourceReasonCode; }
    public void setSourceReasonCode(String value) { sourceReasonCode = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String getSourceDetails() { return sourceDetails; }
    public void setSourceDetails(String value) { sourceDetails = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String getWorkItemId() { return workItemId; }
    public void setWorkItemId(String value) { workItemId = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Long getWorkItemFencingToken() { return workItemFencingToken; }
    public void setWorkItemFencingToken(Long value) { workItemFencingToken = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String getWorkItemPayloadHash() { return workItemPayloadHash; }
    public void setWorkItemPayloadHash(String value) { workItemPayloadHash = value; }
    public ExceptionCategory getCategory() { return category; }
    public void setCategory(ExceptionCategory category) { this.category = category; }
    public String getSubCategory() { return subCategory; }
    public void setSubCategory(String subCategory) { this.subCategory = subCategory; }
    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }
    public List<String> getEvidence() { return evidence; }
    public void setEvidence(List<String> evidence) { this.evidence = evidence; }
    public String getOwnerQueue() { return ownerQueue; }
    public void setOwnerQueue(String ownerQueue) { this.ownerQueue = ownerQueue; }
    public String getRecommendedAction() { return recommendedAction; }
    public void setRecommendedAction(String recommendedAction) { this.recommendedAction = recommendedAction; }
    public Priority getPriority() { return priority; }
    public void setPriority(Priority priority) { this.priority = priority; }
    public ExceptionStatus getStatus() { return status; }
    public void setStatus(ExceptionStatus status) { this.status = status; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
    private Instant updatedAt;
    private Instant resolvedAt;
    private String notes;
    public Instant getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(Instant value) { this.updatedAt = value; }
    public Instant getResolvedAt() { return resolvedAt; }
    public void setResolvedAt(Instant value) { this.resolvedAt = value; }
    public String getNotes() { return notes; }
    public void setNotes(String value) { this.notes = value; }
}
