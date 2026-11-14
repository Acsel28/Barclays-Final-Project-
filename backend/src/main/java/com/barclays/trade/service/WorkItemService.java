package com.barclays.trade.service;

import com.barclays.trade.model.TradeException;
import com.barclays.trade.model.WorkItem;
import com.barclays.trade.repository.WorkItemRepository;
import org.springframework.stereotype.Service;
import java.time.Instant;
import java.util.UUID;
import java.util.Objects;
import java.util.function.BooleanSupplier;
import org.springframework.web.client.RestClientResponseException;
import com.capstone.events.Stages;

@Service
public class WorkItemService {
    private final WorkItemRepository repository;

    public WorkItemService(WorkItemRepository repository) {
        this.repository = repository;
    }

    public synchronized WorkItem createFor(TradeException exception) {
        var existing = repository.findAll().stream()
                .filter(item -> exception.getExceptionId().equals(item.get("exceptionId"))).findFirst();
        if (existing.isPresent()) return repository.findById(String.valueOf(existing.get().get("workItemId")));
        WorkItem item = new WorkItem();
        String id = "WI-" + UUID.nameUUIDFromBytes(exception.getExceptionId().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        item.setId(id);
        item.setWorkItemId(id);
        item.setExceptionId(exception.getExceptionId());
        item.setTradeId(exception.getTradeId());
        item.setTitle("Resolve trade exception: " + exception.getExceptionId());
        item.setOwnerQueue(exception.getOwnerQueue());
        item.setPriority(exception.getPriority());
        item.setCreatedAt(Instant.now());
        try { return repository.save(item); }
        catch (org.springframework.web.client.RestClientResponseException conflict) {
            if (conflict.getStatusCode().value() != 409) throw conflict;
            return repository.findById(id);
        }
    }

    /** Deterministic Kafka path; leaves the legacy REST work-item ID and workflow untouched. */
    public WorkItem createForKafka(TradeException exception, String payloadHash, long fencingToken,
                                   BooleanSupplier claimCurrent) {
        String id = "WI-" + exception.getExceptionId();
        for (int attempt = 0; attempt < 8; attempt++) {
            assertCurrent(claimCurrent);
            WorkItem existing = repository.findOptionalById(id);
            if (existing != null) return reconcile(existing, exception, payloadHash, fencingToken);

            WorkItem item = new WorkItem();
            item.setId(id);
            item.setWorkItemId(id);
            item.setExceptionId(exception.getExceptionId());
            item.setTradeId(exception.getTradeId());
            item.setTitle("Resolve trade exception: " + exception.getExceptionId());
            item.setOwnerQueue(exception.getOwnerQueue());
            item.setPriority(exception.getPriority());
            item.setCreatedAt(Instant.now());
            item.setLinkingPayloadHash(payloadHash);
            item.setLinkingFencingToken(fencingToken);
            assertCurrent(claimCurrent);
            try { return repository.save(item); }
            catch (RestClientResponseException conflict) {
                if (conflict.getStatusCode().value() != 409) throw conflict;
                // A competing create may have won. Re-read and reconcile its deterministic relationship.
            }
        }
        throw new TransientIngestionException("Repeated CouchDB conflicts while creating work item.",
                Stages.WORKITEM_LINKING);
    }

    private static WorkItem reconcile(WorkItem item, TradeException exception, String payloadHash, long fence) {
        if (!Objects.equals(item.getWorkItemId(), "WI-" + exception.getExceptionId())
                || !Objects.equals(item.getExceptionId(), exception.getExceptionId())
                || !Objects.equals(item.getTradeId(), exception.getTradeId())) {
            throw new PermanentIngestionException("Deterministic work-item ID is linked to another business record.",
                    Stages.WORKITEM_LINKING);
        }
        if (item.getLinkingPayloadHash() != null && !item.getLinkingPayloadHash().equals(payloadHash)) {
            throw new PermanentIngestionException("Work-item event payload conflicts with its stored linkage.",
                    Stages.WORKITEM_LINKING);
        }
        if (item.getLinkingFencingToken() != null && item.getLinkingFencingToken() > fence) {
            throw new TransientIngestionException("A newer work-item linking fencing token is persisted.",
                    Stages.WORKITEM_LINKING);
        }
        // Do not overwrite title, assignment, status, comments or other fields on a pre-existing item.
        return item;
    }

    private static void assertCurrent(BooleanSupplier claimCurrent) {
        if (claimCurrent == null || !claimCurrent.getAsBoolean()) {
            throw new TransientIngestionException("Work-item claim is stale or its lease renewal failed.",
                    Stages.WORKITEM_LINKING);
        }
    }
}
