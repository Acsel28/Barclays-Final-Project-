package com.barclays.trade.service;

import com.barclays.trade.model.Confirmation;
import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.ConfirmationRepository;
import com.barclays.trade.repository.TradeRepository;
import com.barclays.trade.enums.TradeStatus;
import org.springframework.stereotype.Service;
import java.time.Instant;
import java.util.UUID;
import org.springframework.web.client.RestClientResponseException;

@Service
public class ConfirmationService {
    @org.springframework.beans.factory.annotation.Autowired
    private TradeProcessingMetrics processingMetrics;
    private final ConfirmationRepository repository;
    private final TradeRepository trades;

    public ConfirmationService(ConfirmationRepository repository, TradeRepository trades) {
        this.repository = repository;
        this.trades = trades;
    }

    /** Idempotently invalidates generated Kafka confirmations while preserving their stored content/PDF source. */
    public void cancelGeneratedForKafka(String tradeId, java.util.function.BooleanSupplier claimCurrent) {
        repository.cancelGeneratedKafkaConfirmations(tradeId, claimCurrent);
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
        if (processingMetrics == null) return generateKafkaDocument(trade, templateId, claimCurrent);
        return processingMetrics.measureStage("CONFIRMATION_GENERATION",
                () -> generateKafkaDocument(trade, templateId, claimCurrent));
    }

    private Confirmation generateKafkaDocument(Trade trade, String templateId, java.util.function.BooleanSupplier claimCurrent) {
        var canonical = trade.canonicalTerms();
        if (canonical.source() != Trade.TradeTermsSource.CONTRACT || canonical.contractTerms() == null
                || canonical.contractTerms().version() == null || templateId == null || templateId.isBlank()) {
            throw new IllegalArgumentException("Kafka confirmation requires canonical versioned terms and a template.");
        }
        var terms = canonical.contractTerms();
        String id = "CNF-" + trade.getTradeId() + "-" + terms.version();
        assertTradeStillActive(trade, claimCurrent);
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
        Confirmation saved;
        boolean created = false;
        Instant persistedAt;
        try {
            saved = repository.save(confirmation);
            persistedAt = Instant.now();
            created = true;
        }
        catch (RestClientResponseException conflict) {
            if (conflict.getStatusCode().value() != 409) throw conflict;
            Confirmation winner = repository.findOptionalById(id);
            if (winner == null) throw conflict;
            saved = verifyKafkaConfirmation(winner, trade, templateId);
            persistedAt = Instant.now();
        }
        try { assertTradeStillActive(trade, claimCurrent); }
        catch (TransientIngestionException cancelledDuringSave) {
            repository.cancelKafkaConfirmation(id, claimCurrent);
            throw cancelledDuringSave;
        }
        if (created && processingMetrics != null) processingMetrics.confirmationSaved(trade, persistedAt);
        return saved;
    }

    /** Called when a delayed confirmation event is replayed after cancellation. */
    public void reconcileCancelledKafkaConfirmation(String tradeId, int version,
                                                    java.util.function.BooleanSupplier claimCurrent) {
        Trade current = trades.findById(tradeId);
        if (current != null && (current.getStatus() == TradeStatus.CANCELLED || TradeIngestionService.cancellationPending(current))) {
            repository.cancelKafkaConfirmation("CNF-" + tradeId + "-" + version, claimCurrent);
        }
    }

    private void assertTradeStillActive(Trade expected, java.util.function.BooleanSupplier claimCurrent) {
        if (!claimCurrent.getAsBoolean()) throw new TransientIngestionException("Confirmation lease is stale.",
                com.capstone.events.Stages.CONFIRMATION);
        Trade current = trades.findById(expected.getTradeId());
        if (current == null || current.getStatus() == TradeStatus.CANCELLED
                || !java.util.Objects.equals(current.getMessageId(), expected.getMessageId())
                || !TradeMessageMapper.sameContractTerms(current.canonicalTerms().contractTerms(), expected.canonicalTerms().contractTerms())) {
            throw new TransientIngestionException("Trade was cancelled or amended while confirmation was being generated.",
                    com.capstone.events.Stages.CONFIRMATION);
        }
    }

    private static Confirmation verifyKafkaConfirmation(Confirmation confirmation, Trade trade, String templateId) {
        if (!"GENERATED".equals(confirmation.getStatus()) || !trade.getTradeId().equals(confirmation.getTradeId())
                || !trade.canonicalTerms().contractTerms().version().equals(confirmation.getTradeVersion())
                || !templateId.equals(confirmation.getTemplateId())
                || !TradeMessageMapper.sameContractTerms(trade.canonicalTerms().contractTerms(), confirmation.getContractTermsSnapshot())) {
            throw new PermanentIngestionException("Deterministic confirmation ID already contains different trade terms.",
                    com.capstone.events.Stages.CONFIRMATION);
        }
        return confirmation;
    }
}
