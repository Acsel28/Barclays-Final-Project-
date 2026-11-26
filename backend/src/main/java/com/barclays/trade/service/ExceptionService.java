package com.barclays.trade.service;

import com.barclays.trade.enums.*;
import com.barclays.trade.model.TradeException;
import com.barclays.trade.repository.ExceptionRepository;
import org.springframework.stereotype.Service;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;
import java.util.function.BooleanSupplier;
import org.springframework.web.client.RestClientResponseException;
import static com.barclays.trade.service.AnalyticsData.*;

@Service
public class ExceptionService {
    public record Classification(ExceptionCategory category, String ownerQueue, String action, Priority priority) {}
    @org.springframework.beans.factory.annotation.Autowired
    private TradeProcessingMetrics processingMetrics;
    private final ExceptionRepository repository;
    public ExceptionService(ExceptionRepository repository) { this.repository = repository; }

    public static Classification classify(List<String> reasons) {
        String combined=canonical(reasons);
        ExceptionCategory category; String queue, action; Priority priority=Priority.MEDIUM;
        if ((combined.contains("compliance") || combined.contains("sanctions"))
                && (combined.contains("review") || combined.contains("flag"))) {
            category=ExceptionCategory.COMPLIANCE_REVIEW; queue="OPERATIONS_REVIEW";
            action="Ask the compliance reviewer to assess the recorded flag. A review flag is not a confirmed violation."; priority=Priority.HIGH;
        } else if (combined.contains("timeout") || combined.contains("technical processing")) {
            category=ExceptionCategory.TECHNICAL_PROCESSING_FAILURE; queue="TECHNOLOGY_SUPPORT";
            action="Investigate the recorded processing failure before attempting an authorized retry."; priority=Priority.HIGH;
        } else if (combined.contains("delay") || combined.contains("overdue")) {
            category=ExceptionCategory.PROCESSING_DELAY; queue="OPERATIONS_REVIEW";
            action="Investigate observed processing age and the recorded delay cause.";
        } else if (combined.contains("workflow") || combined.contains("status inconsisten")) {
            category=ExceptionCategory.WORKFLOW_INCONSISTENCY; queue="OPERATIONS_REVIEW";
            action="Review the inconsistent workflow state and its recorded history."; priority=Priority.HIGH;
        } else if (combined.contains("terms mismatch") || combined.contains("matching dispute")) {
            category=ExceptionCategory.COUNTERPARTY_MATCHING_DISPUTE; queue="OPERATIONS_REVIEW";
            action="Compare the disputed economic terms with the counterparty and request a correction.";
        } else if (combined.contains("discrepancy") || combined.contains("currency is invalid")
                || combined.contains("currency code") || combined.contains("must be greater than")
                || combined.contains("must be finite") || combined.contains("premiumamount must")) {
            category=ExceptionCategory.CURRENCY_AMOUNT_DISCREPANCY; queue="DATA_REMEDIATION";
            action="Verify the supplied amount or currency against the agreed trade terms."; priority=Priority.HIGH;
        } else if (combined.contains("cannot be before") || combined.contains("invalid") || combined.contains("must be buy")
                || combined.contains("must be call")) {
            category=ExceptionCategory.INVALID_TRADE_DATA; queue="DATA_REMEDIATION";
            action="Correct the inconsistent trade fields against the source record."; priority=Priority.HIGH;
        } else if (combined.contains("template")) {
            category=ExceptionCategory.TEMPLATE_ISSUE; queue="TEMPLATE_MAINTENANCE";
            action="Review or create the appropriate confirmation template.";
        } else if (combined.contains("documentation") || combined.contains("document missing")) {
            category=ExceptionCategory.DOCUMENTATION_ISSUE; queue="OPERATIONS_REVIEW";
            action="Obtain and verify the specified missing documentation.";
        } else if (combined.contains("counterparty") || combined.contains("reference") || combined.contains("party is missing")) {
            category=ExceptionCategory.MISSING_STATIC_REFERENCE_DATA; queue="REFERENCE_DATA";
            action="Verify and correct the relevant reference data before further processing.";
        } else if (combined.contains("missing") || combined.contains("required")) {
            category=ExceptionCategory.MISSING_ECONOMIC_DATA; queue="DATA_REMEDIATION";
            action="Obtain missing trade information and verify it against the source record.";
        } else {
            category=ExceptionCategory.BUSINESS_RULE_FAILURE; queue="OPERATIONS_REVIEW";
            action="Review the failed STP rule and determine the required manual action.";
        }
        if (reasons.size()>=3) priority=Priority.HIGH;
        return new Classification(category,queue,action,priority);
    }
    private static String canonical(List<String> reasons) {
        return reasons.stream().filter(Objects::nonNull).map(s->s.trim().toLowerCase(Locale.ROOT).replaceAll("\\s+"," "))
                .filter(s->!s.isBlank()).distinct().sorted().reduce((a,b)->a+"; "+b).orElse("");
    }
    public synchronized TradeException create(String tradeId, List<String> reasons) {
        String issue=canonical(reasons);
        if (tradeId==null || tradeId.isBlank() || issue.isBlank()) throw new IllegalArgumentException("Trade and exception evidence are required.");
        boolean previous=false;
        for (var row:repository.findAll()) {
            if (!tradeId.equals(text(row,"tradeId"))) continue;
            Object evidence=row.get("evidence");
            String existing=evidence instanceof List<?> list ? canonical(list.stream().map(String::valueOf).toList())
                    : canonical(List.of(text(row,"description")));
            if (!issue.equals(existing)) continue;
            previous=true;
            if (unresolved(row)) return repository.findById(text(row,"exceptionId"));
        }
        var classification=classify(reasons);
        TradeException exception=new TradeException();
        String id="EXC-"+(previous ? UUID.randomUUID() : UUID.nameUUIDFromBytes((tradeId+"|"+issue).getBytes(StandardCharsets.UTF_8)));
        exception.setId(id); exception.setExceptionId(id); exception.setTradeId(tradeId);
        exception.setEvidence(List.copyOf(reasons)); exception.setDescription(String.join("; ",reasons));
        exception.setCategory(classification.category()); exception.setSubCategory(classification.category().name());
        exception.setOwnerQueue(classification.ownerQueue()); exception.setRecommendedAction(classification.action());
        exception.setPriority(classification.priority()); exception.setCreatedAt(Instant.now()); exception.setUpdatedAt(exception.getCreatedAt());
        try {return repository.save(exception);}
        catch (org.springframework.web.client.RestClientResponseException conflict) {
            if (conflict.getStatusCode().value()!=409) throw conflict;
            TradeException existing=repository.findById(id);
            if (existing.getStatus()==ExceptionStatus.OPEN || existing.getStatus()==ExceptionStatus.IN_PROGRESS) return existing;
            throw conflict;
        }
    }

    /** Classification-only Kafka operation. It reuses the REST classifier without invoking work-item creation. */
    public TradeException classifyForKafka(String exceptionId, String tradeId, Integer tradeVersion,
                                           String sourceReasonCode, String sourceDetails,
                                           String payloadHash, long fencingToken,
                                           BooleanSupplier claimCurrent) {
        final int maxAttempts = 8;
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            assertClassificationClaim(claimCurrent);
            TradeException exception = repository.findOptionalById(exceptionId);
            if (exception == null) {
                throw new TransientIngestionException("Exception document is not yet available for classification.",
                        com.capstone.events.Stages.CLASSIFICATION);
            }
            if (!Objects.equals(exception.getTradeId(), tradeId)
                    || !Objects.equals(exception.getTradeVersion(), tradeVersion)
                    || sourceReasonCode == null || sourceReasonCode.isBlank()
                    || sourceDetails == null || sourceDetails.isBlank()) {
                throw new PermanentIngestionException("exception.created does not match its persisted exception.",
                        com.capstone.events.Stages.CLASSIFICATION);
            }
            Classification result = classify(exception.getEvidence() == null
                    ? List.of(exception.getDescription() == null ? "" : exception.getDescription())
                    : exception.getEvidence());
            if (exception.getClassificationPayloadHash() != null) {
                if (!Objects.equals(exception.getClassificationPayloadHash(), payloadHash)
                        || !Objects.equals(exception.getSourceReasonCode(), sourceReasonCode)
                        || !Objects.equals(exception.getSourceDetails(), sourceDetails)
                        || !Objects.equals(exception.getOwnerQueue(), result.ownerQueue())
                        || !Objects.equals(exception.getRecommendedAction(), result.action())
                        || exception.getPriority() != result.priority()) {
                    throw new PermanentIngestionException("Persisted exception classification conflicts with this event.",
                            com.capstone.events.Stages.CLASSIFICATION);
                }
                return exception;
            }
            Long previousFence = exception.getClassificationFencingToken();
            if (previousFence != null && previousFence > fencingToken) {
                throw new TransientIngestionException("A newer classification fencing token is persisted.",
                        com.capstone.events.Stages.CLASSIFICATION);
            }
            exception.setOwnerQueue(result.ownerQueue());
            exception.setRecommendedAction(result.action());
            exception.setPriority(result.priority());
            exception.setClassificationPayloadHash(payloadHash);
            exception.setClassificationFencingToken(fencingToken);
            exception.setSourceReasonCode(sourceReasonCode);
            exception.setSourceDetails(sourceDetails);
            exception.setUpdatedAt(Instant.now());
            assertClassificationClaim(claimCurrent);
            try { return repository.save(exception); }
            catch (RestClientResponseException conflict) {
                if (conflict.getStatusCode().value() != 409) throw conflict;
                // Re-read and revalidate the deterministic result and fencing token on the next attempt.
            }
        }
        throw new TransientIngestionException("Repeated CouchDB conflicts while classifying exception.",
                com.capstone.events.Stages.CLASSIFICATION);
    }

    private static void assertClassificationClaim(BooleanSupplier claimCurrent) {
        if (claimCurrent == null || !claimCurrent.getAsBoolean()) {
            throw new TransientIngestionException("Classification claim is stale or its lease renewal failed.",
                    com.capstone.events.Stages.CLASSIFICATION);
        }
    }

    /** Deterministic Kafka STP path; the REST create method above retains its existing semantics. */
    public TradeException createForKafka(String tradeId, int tradeVersion, List<String> reasons, long fencingToken,
                                         String payloadHash, java.util.function.BooleanSupplier claimCurrent) {
        if (processingMetrics == null) return createKafkaDocument(tradeId, tradeVersion, reasons, fencingToken, payloadHash, claimCurrent);
        return processingMetrics.measureStage("EXCEPTION_PERSISTENCE",
                () -> createKafkaDocument(tradeId, tradeVersion, reasons, fencingToken, payloadHash, claimCurrent));
    }

    private TradeException createKafkaDocument(String tradeId, int tradeVersion, List<String> reasons, long fencingToken,
                                               String payloadHash, java.util.function.BooleanSupplier claimCurrent) {
        String issue = canonical(reasons);
        if (tradeId == null || tradeId.isBlank() || tradeVersion < 1 || issue.isBlank()
                || payloadHash == null || payloadHash.isBlank()) {
            throw new IllegalArgumentException("Trade version, exception evidence and payload hash are required.");
        }
        // Reuse existing category selection; queue, priority and remediation belong to the later classifier.
        Classification classification = classify(reasons);
        String wireCategory = ExceptionCategoryWireMapper.map(classification.category()).wireCategory();
        String id = "EXC-" + tradeId + "-" + tradeVersion + "-" + wireCategory;
        TradeException existing = repository.findOptionalById(id);
        if (existing != null) return verifyKafkaException(existing, payloadHash, issue, fencingToken);

        TradeException exception = new TradeException();
        exception.setId(id);
        exception.setExceptionId(id);
        exception.setTradeId(tradeId);
        exception.setTradeVersion(tradeVersion);
        exception.setPayloadHash(payloadHash);
        exception.setFencingToken(fencingToken);
        exception.setEvidence(List.copyOf(reasons));
        exception.setDescription(String.join("; ", reasons));
        exception.setCategory(classification.category());
        exception.setCreatedAt(Instant.now());
        exception.setUpdatedAt(exception.getCreatedAt());
        if (!claimCurrent.getAsBoolean()) throw new TransientIngestionException("Exception lease is stale.",
                com.capstone.events.Stages.EXCEPTION_CREATION);
        try {
            TradeException saved = repository.save(exception);
            Instant persistedAt = Instant.now();
            if (processingMetrics != null) processingMetrics.exceptionSaved(tradeId, tradeVersion, persistedAt);
            return saved;
        }
        catch (RestClientResponseException conflict) {
            if (conflict.getStatusCode().value() != 409) throw conflict;
            TradeException winner = repository.findOptionalById(id);
            if (winner == null) throw conflict;
            return verifyKafkaException(winner, payloadHash, issue, fencingToken);
        }
    }

    private static TradeException verifyKafkaException(TradeException existing, String hash, String issue,
                                                        long fencingToken) {
        String stored = existing.getEvidence() == null ? "" : canonical(existing.getEvidence());
        if (!Objects.equals(existing.getPayloadHash(), hash) || !stored.equals(issue)) {
            throw new PermanentIngestionException("Deterministic exception ID already contains different STP evidence.",
                    com.capstone.events.Stages.EXCEPTION_CREATION);
        }
        if (existing.getFencingToken() != null && existing.getFencingToken() > fencingToken) {
            throw new TransientIngestionException("A newer exception fencing token is already persisted.",
                    com.capstone.events.Stages.EXCEPTION_CREATION);
        }
        return existing;
    }
}
