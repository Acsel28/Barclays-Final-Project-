package com.barclays.trade.model;

import com.barclays.trade.dto.request.TradeRequest;
import com.capstone.events.model.TradeMessage;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.barclays.trade.enums.TradeStatus;
import java.time.Instant;
import java.util.Map;
import java.util.List;
import java.util.LinkedHashMap;

public class Trade extends CouchDocument {
    public enum TradeTermsSource { CONTRACT, LEGACY_REST }
    public record CanonicalTradeTerms(TradeTermsSource source, TradeMessage.Trade contractTerms,
                                      TradeRequest.TradePayload legacyTerms) {}

    private String documentType = "trades";
    private String messageId;
    private String ingestionPayloadHash;
    private Long ingestionFencingToken;
    private String correlationId;
    private String schemaVersion;
    private String tradeId;
    private String sourceSystemTradeId;
    private String productType;
    private TradeRequest.TradePayload tradeDetails;
    private TradeMessage.Trade contractTradeDetails;
    /** Exact decimal text shadow because CouchDB JSON number storage rounds beyond IEEE-754 precision. */
    private Map<String, String> contractFinancialDecimals;
    private TradeStatus status;
    private List<String> enrichmentNotes;
    private Long enrichmentFencingToken;
    private String enrichmentPayloadHash;
    private Boolean stpValidationApproved;
    private List<String> stpValidationReasons;
    private Long stpValidationFencingToken;
    private String stpValidationPayloadHash;
    private String confirmationId;
    private String confirmationPayloadHash;
    private Long confirmationFencingToken;
    private String exceptionPayloadHash;
    private String exceptionId;
    private Long exceptionFencingToken;
    private Long classificationFencingToken;
    private String classificationPayloadHash;
    private Long workItemFencingToken;
    private String workItemPayloadHash;
    private Instant receivedAt;
    private Instant updatedAt;
    private List<OutboxIntent> outbox;
    private List<TradeHistoryEntry> tradeHistory;
    private List<LifecycleEvent> lifecycleEvents;

    /** Kafka term snapshots only; legacy REST documents continue to use tradeDetails. */
    public static class TradeHistoryEntry {
        private TradeMessage.Trade contractTradeDetails;
        private Map<String, String> contractFinancialDecimals;
        private TradeStatus status;
        private String messageId;
        private Instant recordedAt;
        public TradeMessage.Trade getContractTradeDetails() {
            return ExactContractDecimals.restore(contractTradeDetails, contractFinancialDecimals);
        }
        public void setContractTradeDetails(TradeMessage.Trade value) {
            contractTradeDetails = value;
            if (contractFinancialDecimals == null) contractFinancialDecimals = ExactContractDecimals.capture(value);
        }
        public void setCanonicalContractTradeDetails(TradeMessage.Trade value) {
            contractTradeDetails = value;
            contractFinancialDecimals = ExactContractDecimals.capture(value);
        }
        @JsonInclude(JsonInclude.Include.NON_EMPTY)
        public Map<String, String> getContractFinancialDecimals() { return contractFinancialDecimals; }
        public void setContractFinancialDecimals(Map<String, String> value) { contractFinancialDecimals = value; }
        public TradeStatus getStatus() { return status; }
        public void setStatus(TradeStatus value) { status = value; }
        public String getMessageId() { return messageId; }
        public void setMessageId(String value) { messageId = value; }
        public Instant getRecordedAt() { return recordedAt; }
        public void setRecordedAt(Instant value) { recordedAt = value; }
    }

    /** Durable idempotent lifecycle receipt, including CANCEL at the current trade version. */
    public static class LifecycleEvent {
        private String messageId;
        private String eventType;
        private Integer tradeVersion;
        private String payloadHash;
        private Instant receivedAt;
        private Boolean completed;
        public String getMessageId() { return messageId; }
        public void setMessageId(String value) { messageId = value; }
        public String getEventType() { return eventType; }
        public void setEventType(String value) { eventType = value; }
        public Integer getTradeVersion() { return tradeVersion; }
        public void setTradeVersion(Integer value) { tradeVersion = value; }
        public String getPayloadHash() { return payloadHash; }
        public void setPayloadHash(String value) { payloadHash = value; }
        public Instant getReceivedAt() { return receivedAt; }
        public void setReceivedAt(Instant value) { receivedAt = value; }
        public Boolean getCompleted() { return completed; }
        public void setCompleted(Boolean value) { completed = value; }
    }

    public static class OutboxIntent {
        public enum Status { PENDING, PUBLISHED }
        private String eventId;
        private String topic;
        private String key;
        private String payload;
        private Map<String, String> headers;
        private Instant createdAt;
        private Status status;
        private int attemptCount;
        private String lastDiagnostic;
        private Instant publishedAt;

        public String getEventId() { return eventId; }
        public void setEventId(String value) { eventId = value; }
        public String getTopic() { return topic; }
        public void setTopic(String value) { topic = value; }
        public String getKey() { return key; }
        public void setKey(String value) { key = value; }
        public String getPayload() { return payload; }
        public void setPayload(String value) { payload = value; }
        public Map<String, String> getHeaders() { return headers; }
        public void setHeaders(Map<String, String> value) { headers = value; }
        public Instant getCreatedAt() { return createdAt; }
        public void setCreatedAt(Instant value) { createdAt = value; }
        public Status getStatus() { return status; }
        public void setStatus(Status value) { status = value; }
        public int getAttemptCount() { return attemptCount; }
        public void setAttemptCount(int value) { attemptCount = value; }
        public String getLastDiagnostic() { return lastDiagnostic; }
        public void setLastDiagnostic(String value) { lastDiagnostic = value; }
        public Instant getPublishedAt() { return publishedAt; }
        public void setPublishedAt(Instant value) { publishedAt = value; }
    }

    public String getDocumentType() { return documentType; }
    public String getMessageId() { return messageId; }
    public void setMessageId(String messageId) { this.messageId = messageId; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String getIngestionPayloadHash() { return ingestionPayloadHash; }
    public void setIngestionPayloadHash(String value) { ingestionPayloadHash = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Long getIngestionFencingToken() { return ingestionFencingToken; }
    public void setIngestionFencingToken(Long value) { ingestionFencingToken = value; }
    public String getCorrelationId() { return correlationId; }
    public void setCorrelationId(String correlationId) { this.correlationId = correlationId; }
    public String getSchemaVersion() { return schemaVersion; }
    public void setSchemaVersion(String schemaVersion) { this.schemaVersion = schemaVersion; }
    public String getTradeId() { return tradeId; }
    public void setTradeId(String tradeId) { this.tradeId = tradeId; }
    public String getSourceSystemTradeId() { return sourceSystemTradeId; }
    public void setSourceSystemTradeId(String sourceSystemTradeId) { this.sourceSystemTradeId = sourceSystemTradeId; }
    public String getProductType() { return productType; }
    public void setProductType(String productType) { this.productType = productType; }
    public TradeRequest.TradePayload getTradeDetails() { return tradeDetails; }
    public void setTradeDetails(TradeRequest.TradePayload tradeDetails) { this.tradeDetails = tradeDetails; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public TradeMessage.Trade getContractTradeDetails() { return withExactDecimals(contractTradeDetails); }
    public void setContractTradeDetails(TradeMessage.Trade contractTradeDetails) {
        this.contractTradeDetails = contractTradeDetails;
        if (contractFinancialDecimals == null && contractTradeDetails != null) {
            contractFinancialDecimals = ExactContractDecimals.capture(contractTradeDetails);
        }
    }
    public void setCanonicalContractTradeDetails(TradeMessage.Trade value) {
        contractTradeDetails = value;
        contractFinancialDecimals = ExactContractDecimals.capture(value);
    }
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    public Map<String, String> getContractFinancialDecimals() { return contractFinancialDecimals; }
    public void setContractFinancialDecimals(Map<String, String> value) {
        contractFinancialDecimals = value == null ? null : new LinkedHashMap<>(value);
    }
    /**
     * Selects the sole canonical terms representation. Downstream Kafka stages must consume contractTerms;
     * legacy readers continue using tradeDetails. Enrichment, validation, confirmation and PDF services
     * still need explicit adaptation before later Kafka stages are activated.
     */
    @JsonIgnore
    public CanonicalTradeTerms canonicalTerms() {
        return contractTradeDetails != null
                ? new CanonicalTradeTerms(TradeTermsSource.CONTRACT, getContractTradeDetails(), null)
                : new CanonicalTradeTerms(TradeTermsSource.LEGACY_REST, null, tradeDetails);
    }
    private TradeMessage.Trade withExactDecimals(TradeMessage.Trade terms) {
        return ExactContractDecimals.restore(terms, contractFinancialDecimals);
    }
    public TradeStatus getStatus() { return status; }
    public void setStatus(TradeStatus status) { this.status = status; }
    public List<String> getEnrichmentNotes() { return enrichmentNotes; }
    public void setEnrichmentNotes(List<String> enrichmentNotes) { this.enrichmentNotes = enrichmentNotes; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Long getEnrichmentFencingToken() { return enrichmentFencingToken; }
    public void setEnrichmentFencingToken(Long value) { enrichmentFencingToken = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String getEnrichmentPayloadHash() { return enrichmentPayloadHash; }
    public void setEnrichmentPayloadHash(String value) { enrichmentPayloadHash = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Boolean getStpValidationApproved() { return stpValidationApproved; }
    public void setStpValidationApproved(Boolean value) { stpValidationApproved = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public List<String> getStpValidationReasons() { return stpValidationReasons; }
    public void setStpValidationReasons(List<String> value) { stpValidationReasons = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Long getStpValidationFencingToken() { return stpValidationFencingToken; }
    public void setStpValidationFencingToken(Long value) { stpValidationFencingToken = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String getStpValidationPayloadHash() { return stpValidationPayloadHash; }
    public void setStpValidationPayloadHash(String value) { stpValidationPayloadHash = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String getConfirmationId() { return confirmationId; }
    public void setConfirmationId(String value) { confirmationId = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String getConfirmationPayloadHash() { return confirmationPayloadHash; }
    public void setConfirmationPayloadHash(String value) { confirmationPayloadHash = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Long getConfirmationFencingToken() { return confirmationFencingToken; }
    public void setConfirmationFencingToken(Long value) { confirmationFencingToken = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String getExceptionPayloadHash() { return exceptionPayloadHash; }
    public void setExceptionPayloadHash(String value) { exceptionPayloadHash = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String getExceptionId() { return exceptionId; }
    public void setExceptionId(String value) { exceptionId = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Long getExceptionFencingToken() { return exceptionFencingToken; }
    public void setExceptionFencingToken(Long value) { exceptionFencingToken = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Long getClassificationFencingToken() { return classificationFencingToken; }
    public void setClassificationFencingToken(Long value) { classificationFencingToken = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String getClassificationPayloadHash() { return classificationPayloadHash; }
    public void setClassificationPayloadHash(String value) { classificationPayloadHash = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Long getWorkItemFencingToken() { return workItemFencingToken; }
    public void setWorkItemFencingToken(Long value) { workItemFencingToken = value; }
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String getWorkItemPayloadHash() { return workItemPayloadHash; }
    public void setWorkItemPayloadHash(String value) { workItemPayloadHash = value; }
    public Instant getReceivedAt() { return receivedAt; }
    public void setReceivedAt(Instant receivedAt) { this.receivedAt = receivedAt; }
    public Instant getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(Instant updatedAt) { this.updatedAt = updatedAt; }
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    public List<OutboxIntent> getOutbox() { return outbox; }
    public void setOutbox(List<OutboxIntent> value) { outbox = value; }
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    public List<TradeHistoryEntry> getTradeHistory() { return tradeHistory; }
    public void setTradeHistory(List<TradeHistoryEntry> value) { tradeHistory = value; }
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    public List<LifecycleEvent> getLifecycleEvents() { return lifecycleEvents; }
    public void setLifecycleEvents(List<LifecycleEvent> value) { lifecycleEvents = value; }
}
