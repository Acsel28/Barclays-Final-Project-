package com.barclays.trade.service;

import com.barclays.trade.enums.TradeStatus;
import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.TradeRepository;
import com.capstone.events.model.TradeMessage;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClientResponseException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.BooleanSupplier;

/** Runs only enrichment business rules and atomically persists their result with the trade.enriched intent. */
@Service
public class TradeEnrichmentService {
    private static final int MAX_CAS_ATTEMPTS = 8;

    private final EnrichmentService enrichmentService;
    private final TradeEnrichedOutboxFactory outboxFactory;
    private final TradeRepository trades;

    public TradeEnrichmentService(EnrichmentService enrichmentService,
                                  TradeEnrichedOutboxFactory outboxFactory,
                                  TradeRepository trades) {
        this.enrichmentService = enrichmentService;
        this.outboxFactory = outboxFactory;
        this.trades = trades;
    }

    public EnrichmentResult enrichAndPersist(TradeMessage message, String payloadHash, long fencingToken,
                                             BooleanSupplier claimIsCurrent) {
        var businessResult = enrichmentService.enrichContract(message.trade());
        Trade.OutboxIntent intent = outboxFactory.create(message, businessResult);
        EnrichmentResult persisted = persist(message, payloadHash, businessResult, intent, fencingToken,
                claimIsCurrent);
        return new EnrichmentResult(persisted.outcome(), businessResult, persisted.message());
    }

    private EnrichmentResult persist(TradeMessage message, String payloadHash,
                                     EnrichmentService.EnrichmentResult result,
                                     Trade.OutboxIntent intent, long fencingToken,
                                     BooleanSupplier claimIsCurrent) {
        var header = message.messageHeader();
        var contractTrade = message.trade();
        if (payloadHash == null || payloadHash.isBlank() || claimIsCurrent == null) {
            return EnrichmentResult.retry(result, "Enrichment idempotency metadata is required.");
        }

        for (int attempt = 0; attempt < MAX_CAS_ATTEMPTS; attempt++) {
            assertCurrent(claimIsCurrent);
            Trade existing = trades.findById(contractTrade.tradeId());
            if (existing == null) return EnrichmentResult.retry(result, "Accepted trade is not yet available in CouchDB.");

            if (!Objects.equals(existing.getMessageId(), header.messageId())
                    || !Objects.equals(existing.getCorrelationId(), header.correlationId())
                    || !Objects.equals(existing.getSchemaVersion(), header.schemaVersion())
                    || existing.canonicalTerms().source() != Trade.TradeTermsSource.CONTRACT
                    || !TradeMessageMapper.sameContractTerms(existing.canonicalTerms().contractTerms(), contractTrade)) {
                return EnrichmentResult.conflict(result, "Stored trade does not match the accepted contract event.");
            }
            String storedHash = existing.getEnrichmentPayloadHash();
            if (storedHash != null && !storedHash.equals(payloadHash)) {
                return EnrichmentResult.conflict(result, "Accepted event payload differs from persisted enrichment input.");
            }

            Long persistedToken = existing.getEnrichmentFencingToken();
            if (persistedToken != null && fencingToken < persistedToken) {
                return EnrichmentResult.retry(result, "A newer enrichment fencing token is already persisted.");
            }

            Trade.OutboxIntent priorIntent = findIntent(existing, intent.getEventId());
            if (priorIntent != null) {
                return Objects.equals(storedHash, payloadHash) && sameIntent(priorIntent, intent)
                        ? EnrichmentResult.recovered(result, "Enrichment and outbox intent already persisted.")
                        : EnrichmentResult.conflict(result, "Deterministic enrichment event identity has different content.");
            }

            List<Trade.OutboxIntent> intents = existing.getOutbox() == null
                    ? new ArrayList<>() : new ArrayList<>(existing.getOutbox());
            intents.add(intent);
            existing.setOutbox(intents);
            existing.setEnrichmentNotes(result.issues());
            existing.setEnrichmentFencingToken(fencingToken);
            existing.setEnrichmentPayloadHash(payloadHash);
            if (existing.getStatus() == TradeStatus.RECEIVED) existing.setStatus(TradeStatus.ENRICHED);
            existing.setUpdatedAt(Instant.now());

            assertCurrent(claimIsCurrent);
            try {
                trades.save(existing);
                return EnrichmentResult.enriched(result, "Enrichment and outbox intent persisted.");
            } catch (RestClientResponseException conflict) {
                if (conflict.getStatusCode().value() != 409) throw conflict;
                // Re-read the latest _rev and reconcile before retrying the targeted update.
            }
        }
        return EnrichmentResult.retry(result, "Repeated CouchDB revision conflicts while persisting enrichment.");
    }

    private static Trade.OutboxIntent findIntent(Trade trade, String eventId) {
        if (trade.getOutbox() == null) return null;
        return trade.getOutbox().stream().filter(intent -> eventId.equals(intent.getEventId()))
                .findFirst().orElse(null);
    }

    private static boolean sameIntent(Trade.OutboxIntent left, Trade.OutboxIntent right) {
        return Objects.equals(left.getTopic(), right.getTopic())
                && Objects.equals(left.getKey(), right.getKey())
                && Objects.equals(left.getPayload(), right.getPayload())
                && Objects.equals(left.getHeaders(), right.getHeaders());
    }

    private static void assertCurrent(BooleanSupplier claimIsCurrent) {
        if (!claimIsCurrent.getAsBoolean()) {
            throw new TransientIngestionException("Enrichment idempotency lease is stale or renewal failed.",
                    com.capstone.events.Stages.ENRICHMENT);
        }
    }

    public record EnrichmentResult(Outcome outcome, EnrichmentService.EnrichmentResult businessResult,
                                  String message) {
        public enum Outcome { ENRICHED, RECOVERED, CONFLICT, RETRY }
        static EnrichmentResult enriched(EnrichmentService.EnrichmentResult result, String message) {
            return new EnrichmentResult(Outcome.ENRICHED, result, message);
        }
        static EnrichmentResult recovered(EnrichmentService.EnrichmentResult result, String message) {
            return new EnrichmentResult(Outcome.RECOVERED, result, message);
        }
        static EnrichmentResult conflict(EnrichmentService.EnrichmentResult result, String message) {
            return new EnrichmentResult(Outcome.CONFLICT, result, message);
        }
        static EnrichmentResult retry(EnrichmentService.EnrichmentResult result, String message) {
            return new EnrichmentResult(Outcome.RETRY, result, message);
        }
    }
}
