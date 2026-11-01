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

    public WorkItem createFor(TradeException exception) {
        WorkItem item = new WorkItem();
        String id = "WI-" + UUID.randomUUID();
        item.setId(id);
        item.setWorkItemId(id);
        item.setExceptionId(exception.getExceptionId());
        item.setTradeId(exception.getTradeId());
        item.setTitle("Resolve trade exception: " + exception.getExceptionId());
        item.setOwnerQueue(exception.getOwnerQueue());
        item.setPriority(exception.getPriority());
        item.setCreatedAt(Instant.now());
        return repository.save(item);
    }
}
