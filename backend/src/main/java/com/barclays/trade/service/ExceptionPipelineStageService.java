package com.barclays.trade.service;

import com.barclays.trade.enums.ExceptionCategory;
import com.barclays.trade.model.Trade;
import com.barclays.trade.model.TradeException;
import com.barclays.trade.model.WorkItem;
import com.barclays.trade.repository.ExceptionRepository;
import com.barclays.trade.repository.TradeRepository;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import com.capstone.events.model.ExceptionClassifiedMessage;
import com.capstone.events.model.ExceptionCreatedMessage;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClientResponseException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.BooleanSupplier;

/** Coordinates classification and linking while keeping the existing business services as the rule owners. */
@Service
public class ExceptionPipelineStageService {
    private static final int MAX_CAS_ATTEMPTS = 8;
    private final ExceptionService exceptions;
    private final ExceptionRepository exceptionRepository;
    private final WorkItemService workItems;
    private final TradeRepository trades;
    private final ExceptionPipelineOutboxFactory events;

    public ExceptionPipelineStageService(ExceptionService exceptions, ExceptionRepository exceptionRepository,
                                         WorkItemService workItems, TradeRepository trades,
                                         ExceptionPipelineOutboxFactory events) {
        this.exceptions = exceptions;
        this.exceptionRepository = exceptionRepository;
        this.workItems = workItems;
        this.trades = trades;
        this.events = events;
    }

    public void classify(ExceptionCreatedMessage event, String eventType, String raw, String hash,
                         long fence, BooleanSupplier claimCurrent) {
        var data = event.exception();
        TradeException persisted = exceptionRepository.findOptionalById(data.exceptionId());
        if (persisted == null) throw transientFailure("Exception document is not yet available for classification.", Stages.CLASSIFICATION);
        if (!Objects.equals(persisted.getTradeId(), data.tradeId())
                || !Objects.equals(persisted.getTradeVersion(), data.tradeVersion())
                || !Objects.equals(ExceptionCategoryWireMapper.map(persisted.getCategory()).wireCategory(), data.category())
                || persisted.getEvidence() == null
                || persisted.getEvidence().stream().anyMatch(reason -> !data.details().contains(reason))) {
            throw permanent("exception.created content does not match the persisted exception document.", Stages.CLASSIFICATION);
        }
        var ruleResult = ExceptionService.classify(persisted.getEvidence());
        if (ruleResult.category() != persisted.getCategory()) {
            throw permanent("Persisted internal exception category differs from the existing classification rule.", Stages.CLASSIFICATION);
        }
        assertCurrent(claimCurrent, Stages.CLASSIFICATION);
        TradeException classified = exceptions.classifyForKafka(data.exceptionId(), data.tradeId(), data.tradeVersion(),
                data.reasonCode(), data.details(), hash, fence, claimCurrent);
        Trade.OutboxIntent intent = events.classified(event, eventType, classified);
        persistOutbox(data.tradeId(), data.exceptionId(), intent, fence, hash, claimCurrent, Stages.CLASSIFICATION);
    }

    public void linkWorkItem(ExceptionClassifiedMessage event, String eventType, String hash,
                             long fence, BooleanSupplier claimCurrent) {
        var data = event.classification();
        TradeException exception = exceptionRepository.findOptionalById(data.exceptionId());
        if (exception == null) throw transientFailure("Exception document is not yet available for work-item linking.", Stages.WORKITEM_LINKING);
        if (!Objects.equals(exception.getTradeId(), data.tradeId())
                || !Objects.equals(exception.getTradeVersion(), data.tradeVersion())
                || !Objects.equals(exception.getCategory().name(), data.category())
                || !Objects.equals(exception.getOwnerQueue(), data.ownerQueue())
                || !Objects.equals(exception.getRecommendedAction(), data.action())
                || exception.getPriority() == null || !Objects.equals(exception.getPriority().name(), data.priority())
                || !Objects.equals(exception.getDescription(), data.reason())) {
            throw permanent("exception.classified content does not match persisted classification.", Stages.WORKITEM_LINKING);
        }
        assertCurrent(claimCurrent, Stages.WORKITEM_LINKING);
        WorkItem item = workItems.createForKafka(exception, hash, fence, claimCurrent);
        linkException(exception.getExceptionId(), item.getWorkItemId(), hash, fence, claimCurrent);
        Trade.OutboxIntent linked = events.linked(event, eventType, item, exception.getTradeVersion());
        List<Trade.OutboxIntent> intents = new ArrayList<>();
        intents.add(linked);
        if (exception.getCategory() == ExceptionCategory.COMPLIANCE_REVIEW) {
            intents.add(events.manualReview(event, eventType, exception, item.getWorkItemId()));
        }
        persistOutboxes(exception.getTradeId(), exception.getExceptionId(), intents, fence, hash,
                claimCurrent, Stages.WORKITEM_LINKING);
    }

    private void linkException(String exceptionId, String workItemId, String hash, long fence,
                               BooleanSupplier claimCurrent) {
        for (int attempt = 0; attempt < MAX_CAS_ATTEMPTS; attempt++) {
            assertCurrent(claimCurrent, Stages.WORKITEM_LINKING);
            TradeException current = exceptionRepository.findOptionalById(exceptionId);
            if (current == null) throw transientFailure("Exception disappeared during work-item linking.", Stages.WORKITEM_LINKING);
            if (current.getWorkItemId() != null) {
                if (!Objects.equals(current.getWorkItemId(), workItemId)
                        || (current.getWorkItemPayloadHash() != null && !Objects.equals(current.getWorkItemPayloadHash(), hash))) {
                    throw permanent("Exception is already linked to conflicting work-item content.", Stages.WORKITEM_LINKING);
                }
                Long previousFence = current.getWorkItemFencingToken();
                if (previousFence != null && previousFence > fence) throw transientFailure("A newer work-item fencing token is persisted.", Stages.WORKITEM_LINKING);
                return;
            }
            Long previousFence = current.getWorkItemFencingToken();
            if (previousFence != null && previousFence > fence) throw transientFailure("A newer work-item fencing token is persisted.", Stages.WORKITEM_LINKING);
            current.setWorkItemId(workItemId);
            current.setWorkItemPayloadHash(hash);
            current.setWorkItemFencingToken(fence);
            current.setUpdatedAt(Instant.now());
            assertCurrent(claimCurrent, Stages.WORKITEM_LINKING);
            try { exceptionRepository.save(current); return; }
            catch (RestClientResponseException conflict) {
                if (conflict.getStatusCode().value() != 409) throw conflict;
            }
        }
        throw transientFailure("Repeated CouchDB conflicts while linking exception and work item.", Stages.WORKITEM_LINKING);
    }

    private void persistOutbox(String tradeId, String exceptionId, Trade.OutboxIntent intent, long fence,
                               String hash, BooleanSupplier claimCurrent, String stage) {
        persistOutboxes(tradeId, exceptionId, List.of(intent), fence, hash, claimCurrent, stage);
    }

    private void persistOutboxes(String tradeId, String exceptionId, List<Trade.OutboxIntent> outputs, long fence,
                                 String hash, BooleanSupplier claimCurrent, String stage) {
        for (int attempt = 0; attempt < MAX_CAS_ATTEMPTS; attempt++) {
            assertCurrent(claimCurrent, stage);
            Trade trade = trades.findById(tradeId);
            if (trade == null) throw transientFailure("Trade document is not yet available for exception pipeline output.", stage);
            if (!Objects.equals(trade.getExceptionId(), exceptionId)) {
                throw permanent("Trade document does not reference the expected exception.", stage);
            }
            List<Trade.OutboxIntent> current = trade.getOutbox() == null
                    ? new ArrayList<>() : new ArrayList<>(trade.getOutbox());
            for (Trade.OutboxIntent wanted : outputs) {
                Trade.OutboxIntent existing = current.stream().filter(item -> wanted.getEventId().equals(item.getEventId())).findFirst().orElse(null);
                if (existing != null) {
                    if (!sameIntent(existing, wanted)) throw permanent("Outbox event identity contains conflicting content.", stage);
                } else current.add(wanted);
            }
            boolean added = current.size() != (trade.getOutbox() == null ? 0 : trade.getOutbox().size());
            Long previousFence = stage.equals(Stages.CLASSIFICATION)
                    ? trade.getClassificationFencingToken() : trade.getWorkItemFencingToken();
            if (previousFence != null && previousFence > fence) throw transientFailure("A newer exception-stage fencing token is persisted.", stage);
            if (stage.equals(Stages.CLASSIFICATION)) {
                if (trade.getClassificationPayloadHash() != null && !Objects.equals(trade.getClassificationPayloadHash(), hash)) {
                    throw permanent("Trade already contains a different classification payload.", stage);
                }
                trade.setClassificationPayloadHash(hash);
                trade.setClassificationFencingToken(fence);
            } else {
                if (trade.getWorkItemPayloadHash() != null && !Objects.equals(trade.getWorkItemPayloadHash(), hash)) {
                    throw permanent("Trade already contains a different work-item payload.", stage);
                }
                trade.setWorkItemPayloadHash(hash);
                trade.setWorkItemFencingToken(fence);
            }
            if (!added && previousFence != null && previousFence == fence) return;
            trade.setOutbox(current);
            trade.setUpdatedAt(Instant.now());
            assertCurrent(claimCurrent, stage);
            try { trades.save(trade); return; }
            catch (RestClientResponseException conflict) {
                if (conflict.getStatusCode().value() != 409) throw conflict;
                // Re-read the current trade revision and reconcile deterministic event identities.
            }
        }
        throw transientFailure("Repeated CouchDB conflicts while persisting exception outbox intent.", stage);
    }

    private static boolean sameIntent(Trade.OutboxIntent a, Trade.OutboxIntent b) {
        return Objects.equals(a.getTopic(), b.getTopic()) && Objects.equals(a.getKey(), b.getKey())
                && Objects.equals(a.getPayload(), b.getPayload()) && Objects.equals(a.getHeaders(), b.getHeaders());
    }
    private static void assertCurrent(BooleanSupplier current, String stage) {
        if (current == null || !current.getAsBoolean()) throw transientFailure("Stage lease is stale or renewal failed.", stage);
    }
    private static TransientIngestionException transientFailure(String message, String stage) {
        return new TransientIngestionException(message, stage);
    }
    private static PermanentIngestionException permanent(String message, String stage) {
        return new PermanentIngestionException(message, stage);
    }
}
