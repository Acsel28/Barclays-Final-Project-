package com.barclays.trade.service;

import com.barclays.trade.model.TradeException;
import com.barclays.trade.model.WorkItem;
import com.barclays.trade.repository.WorkItemRepository;
import org.springframework.stereotype.Service;
import java.time.Instant;
import java.util.UUID;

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
}
