package com.barclays.trade.service;

import com.barclays.trade.model.Confirmation;
import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.ConfirmationRepository;
import org.springframework.stereotype.Service;
import java.time.Instant;
import java.util.UUID;

@Service
public class ConfirmationService {
    private final ConfirmationRepository repository;

    public ConfirmationService(ConfirmationRepository repository) {
        this.repository = repository;
    }

    public Confirmation generate(Trade trade, String templateId) {
        Confirmation confirmation = new Confirmation();
        String id = "CNF-" + UUID.randomUUID();
        confirmation.setId(id);
        confirmation.setConfirmationId(id);
        confirmation.setTradeId(trade.getTradeId());
        confirmation.setTemplateId(templateId);
        confirmation.setStatus("GENERATED");
        confirmation.setGeneratedAt(Instant.now());
        confirmation.setContent("SIMULATED CONFIRMATION\nTrade ID: " + trade.getTradeId()
                + "\nProduct: " + trade.getProductType()
                + "\nTemplate: " + templateId
                + "\nNotional: " + trade.getTradeDetails().economics().notionalAmount()
                + " " + trade.getTradeDetails().economics().notionalCurrency());
        return repository.save(confirmation);
    }
}
