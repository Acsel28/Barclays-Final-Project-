package com.barclays.trade.service;

import com.barclays.trade.model.Confirmation;
import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.ConfirmationRepository;
import org.springframework.stereotype.Service;
import java.time.Instant;
import java.util.UUID;
import org.springframework.web.client.RestClientResponseException;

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

    /** Deterministic Kafka path. The REST generate method intentionally retains its existing ID and behavior. */
    public Confirmation generateForKafka(Trade trade, String templateId, java.util.function.BooleanSupplier claimCurrent) {
        var canonical = trade.canonicalTerms();
        if (canonical.source() != Trade.TradeTermsSource.CONTRACT || canonical.contractTerms() == null
                || canonical.contractTerms().version() == null || templateId == null || templateId.isBlank()) {
            throw new IllegalArgumentException("Kafka confirmation requires canonical versioned terms and a template.");
        }
        var terms = canonical.contractTerms();
        String id = "CNF-" + trade.getTradeId() + "-" + terms.version();
        Confirmation existing = repository.findOptionalById(id);
        if (existing != null) return verifyKafkaConfirmation(existing, trade, templateId);

        Confirmation confirmation = new Confirmation();
        confirmation.setId(id);
        confirmation.setConfirmationId(id);
        confirmation.setTradeId(trade.getTradeId());
        confirmation.setTradeVersion(terms.version());
        confirmation.setTemplateId(templateId);
        confirmation.setFormat("HTML");
        confirmation.setStatus("GENERATED");
        confirmation.setGeneratedAt(Instant.now());
        confirmation.setContractTermsSnapshot(terms);
        var economics = terms.economics();
        confirmation.setContent("SIMULATED CONFIRMATION\nTrade ID: " + trade.getTradeId()
                + "\nProduct: " + terms.productType() + "\nTemplate: " + templateId
                + "\nNotional: " + (economics == null || economics.notionalAmount() == null
                ? "Not provided" : economics.notionalAmount().toPlainString())
                + (economics == null || economics.notionalCurrency() == null ? "" : " " + economics.notionalCurrency()));
        if (!claimCurrent.getAsBoolean()) throw new TransientIngestionException("Confirmation lease is stale.",
                com.capstone.events.Stages.CONFIRMATION);
        try { return repository.save(confirmation); }
        catch (RestClientResponseException conflict) {
            if (conflict.getStatusCode().value() != 409) throw conflict;
            Confirmation winner = repository.findOptionalById(id);
            if (winner == null) throw conflict;
            return verifyKafkaConfirmation(winner, trade, templateId);
        }
    }

    private static Confirmation verifyKafkaConfirmation(Confirmation confirmation, Trade trade, String templateId) {
        if (!"GENERATED".equals(confirmation.getStatus()) || !trade.getTradeId().equals(confirmation.getTradeId())
                || !trade.canonicalTerms().contractTerms().version().equals(confirmation.getTradeVersion())
                || !templateId.equals(confirmation.getTemplateId())
                || !trade.canonicalTerms().contractTerms().equals(confirmation.getContractTermsSnapshot())) {
            throw new PermanentIngestionException("Deterministic confirmation ID already contains different trade terms.",
                    com.capstone.events.Stages.CONFIRMATION);
        }
        return confirmation;
    }
}
