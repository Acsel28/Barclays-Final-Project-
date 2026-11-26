package com.barclays.trade.service;

import com.barclays.trade.enums.TradeStatus;
import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.TradeRepository;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import com.capstone.events.model.TradeEnrichedMessage;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClientResponseException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.BooleanSupplier;

/** Runs only the existing STP rules and atomically persists their result with stp.validated intent. */
@Service
public class TradeStpValidationService {
    private static final int MAX_CAS_ATTEMPTS = 8;

    private final StpValidationService businessRules;
    private final TradeStpValidatedOutboxFactory outboxFactory;
    private final TradeRepository trades;

    public TradeStpValidationService(StpValidationService businessRules,
                                     TradeStpValidatedOutboxFactory outboxFactory,
                                     TradeRepository trades) {
        this.businessRules = businessRules;
        this.outboxFactory = outboxFactory;
        this.trades = trades;
    }

    public ProcessingResult validateAndPersist(TradeEnrichedMessage message, String originalPayload,
                                               String payloadHash, long fencingToken,
                                               BooleanSupplier claimIsCurrent) {
        var businessResult = businessRules.validateContract(message.messageHeader(), message.trade(),
                message.enrichment());
        var intent = outboxFactory.create(message, businessResult);
        return persist(message, originalPayload, payloadHash, businessResult, intent, fencingToken, claimIsCurrent);
    }

    private ProcessingResult persist(TradeEnrichedMessage message, String originalPayload, String payloadHash,
                                     StpValidationService.StpResult result, Trade.OutboxIntent outputIntent,
                                     long fencingToken, BooleanSupplier claimIsCurrent) {
        if (originalPayload == null || payloadHash == null || payloadHash.isBlank() || claimIsCurrent == null) {
            return ProcessingResult.retry(result, "STP idempotency metadata is required.");
        }
        var header = message.messageHeader();
        var terms = message.trade();
        String inputEventId = header.messageId() + "::" + Stages.ENRICHMENT + "::" + Topics.TRADE_ENRICHED;

        for (int attempt = 0; attempt < MAX_CAS_ATTEMPTS; attempt++) {
            assertCurrent(claimIsCurrent);
            Trade existing = trades.findById(terms.tradeId());
            if (existing == null) return ProcessingResult.retry(result, "Enriched trade is not yet available in CouchDB.");

            if (!Objects.equals(existing.getMessageId(), header.messageId())
                    || !Objects.equals(existing.getCorrelationId(), header.correlationId())
                    || !Objects.equals(existing.getSchemaVersion(), header.schemaVersion())
                    || existing.canonicalTerms().source() != Trade.TradeTermsSource.CONTRACT
                    || !TradeMessageMapper.sameContractTerms(existing.canonicalTerms().contractTerms(), terms)) {
                return ProcessingResult.conflict(result, "Stored trade does not match the enriched contract event.");
            }

            Trade.OutboxIntent inputIntent = findIntent(existing, inputEventId);
            if (inputIntent == null || !Topics.TRADE_ENRICHED.equals(inputIntent.getTopic())
                    || !Objects.equals(inputIntent.getKey(), terms.tradeId())
                    || !Objects.equals(TradeRawIngestionListener.sha256(inputIntent.getPayload()),
                    TradeRawIngestionListener.sha256(originalPayload))) {
                return ProcessingResult.conflict(result, "Enriched event does not match the persisted enrichment intent.");
            }

            String storedHash = existing.getStpValidationPayloadHash();
            Trade.OutboxIntent priorIntent = findIntent(existing, outputIntent.getEventId());
            if (storedHash != null || priorIntent != null) {
                return Objects.equals(storedHash, payloadHash) && priorIntent != null
                        && sameIntent(priorIntent, outputIntent)
                        && Objects.equals(existing.getStpValidationApproved(), result.approved())
                        && Objects.equals(existing.getStpValidationReasons(), result.reasons())
                        ? ProcessingResult.recovered(result, "STP result and outbox intent already persisted.")
                        : ProcessingResult.conflict(result, "Deterministic STP event identity has different content.");
            }

            Long persistedToken = existing.getStpValidationFencingToken();
            if (persistedToken != null && fencingToken < persistedToken) {
                return ProcessingResult.retry(result, "A newer STP fencing token is already persisted.");
            }
            if (existing.getStatus() != TradeStatus.ENRICHED) {
                return ProcessingResult.conflict(result, "Trade is not in the expected ENRICHED state for STP validation.");
            }

            List<Trade.OutboxIntent> intents = existing.getOutbox() == null
                    ? new ArrayList<>() : new ArrayList<>(existing.getOutbox());
            intents.add(outputIntent);
            existing.setOutbox(intents);
            existing.setStpValidationApproved(result.approved());
            existing.setStpValidationReasons(result.reasons());
            existing.setStpValidationPayloadHash(payloadHash);
            existing.setStpValidationFencingToken(fencingToken);
            // A failed STP decision remains ENRICHED until a later exception stage owns exception routing.
            if (result.approved()) existing.setStatus(TradeStatus.STP_APPROVED);
            existing.setUpdatedAt(Instant.now());

            assertCurrent(claimIsCurrent);
            try {
                trades.save(existing);
                return ProcessingResult.persisted(result, "STP result and outbox intent persisted.");
            } catch (RestClientResponseException conflict) {
                if (conflict.getStatusCode().value() != 409) throw conflict;
                // Re-read latest _rev and reconcile the deterministic result before retrying.
            }
        }
        return ProcessingResult.retry(result, "Repeated CouchDB revision conflicts while persisting STP result.");
    }

    private static Trade.OutboxIntent findIntent(Trade trade, String eventId) {
        if (trade.getOutbox() == null) return null;
        return trade.getOutbox().stream().filter(intent -> eventId.equals(intent.getEventId())).findFirst().orElse(null);
    }

    private static boolean sameIntent(Trade.OutboxIntent left, Trade.OutboxIntent right) {
        return Objects.equals(left.getTopic(), right.getTopic())
                && Objects.equals(left.getKey(), right.getKey())
                && Objects.equals(left.getPayload(), right.getPayload())
                && Objects.equals(left.getHeaders(), right.getHeaders());
    }

    private static void assertCurrent(BooleanSupplier claimIsCurrent) {
        if (!claimIsCurrent.getAsBoolean()) {
            throw new TransientIngestionException("STP idempotency lease is stale or renewal failed.", Stages.STP_VALIDATION);
        }
    }

    public record ProcessingResult(Outcome outcome, StpValidationService.StpResult businessResult, String message) {
        public enum Outcome { PERSISTED, RECOVERED, CONFLICT, RETRY }
        static ProcessingResult persisted(StpValidationService.StpResult result, String message) {
            return new ProcessingResult(Outcome.PERSISTED, result, message);
        }
        static ProcessingResult recovered(StpValidationService.StpResult result, String message) {
            return new ProcessingResult(Outcome.RECOVERED, result, message);
        }
        static ProcessingResult conflict(StpValidationService.StpResult result, String message) {
            return new ProcessingResult(Outcome.CONFLICT, result, message);
        }
        static ProcessingResult retry(StpValidationService.StpResult result, String message) {
            return new ProcessingResult(Outcome.RETRY, result, message);
        }
    }
}
