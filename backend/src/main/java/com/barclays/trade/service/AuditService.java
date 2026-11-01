package com.barclays.trade.service;

import com.barclays.trade.model.AuditEvent;
import com.barclays.trade.repository.AuditRepository;
import org.springframework.stereotype.Service;
import java.time.Instant;
import java.util.UUID;

@Service
public class AuditService {
    private final AuditRepository repository;

    public AuditService(AuditRepository repository) {
        this.repository = repository;
    }

    public void record(String tradeId, String action, String details) {
        AuditEvent event = new AuditEvent();
        event.setId("AUD-" + UUID.randomUUID());
        event.setAuditId(event.getId());
        event.setTradeId(tradeId);
        event.setAction(action);
        event.setDetails(details);
        event.setTimestamp(Instant.now());
        repository.save(event);
    }
}
