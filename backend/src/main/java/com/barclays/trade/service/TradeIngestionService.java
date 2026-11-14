package com.barclays.trade.service;

import com.barclays.trade.enums.TradeStatus;
import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.TradeRepository;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClientResponseException;

import java.time.Instant;
import java.util.List;
import java.util.function.BooleanSupplier;

/** Ingestion-only persistence boundary for future Kafka intake. */
@Service
public class TradeIngestionService {
    private final TradeRepository tradeRepository;
    private final TradeMessageMapper mapper;

    public TradeIngestionService(TradeRepository tradeRepository, TradeMessageMapper mapper) {
        this.tradeRepository = tradeRepository;
        this.mapper = mapper;
    }

    public IngestionResult ingest(com.capstone.events.model.TradeMessage message) {
        final TradeMessageMapper.TradeIngestionCommand command;
        try {
            command = mapper.toIngestionCommand(message);
        } catch (IllegalArgumentException invalid) {
            return IngestionResult.rejected(invalid.getMessage());
        }

        String tradeId = command.trade().tradeId();
        if (tradeRepository.findAll().stream().anyMatch(row -> tradeId.equals(row.get("tradeId")))) {
            return IngestionResult.conflict("Trade ID already exists.");
        }

        Trade document = new Trade();
        document.setId(tradeId);
        document.setTradeId(tradeId);
        document.setMessageId(command.messageId());
        document.setCorrelationId(command.correlationId());
        document.setSchemaVersion(command.schemaVersion());
        document.setSourceSystemTradeId(command.trade().sourceSystemTradeId());
        document.setProductType(command.trade().productType());
        document.setContractTradeDetails(command.trade());
        document.setTradeDetails(mapper.toLegacyPayload(command.trade()));
        document.setStatus(TradeStatus.RECEIVED);
        document.setReceivedAt(Instant.now());
        document.setUpdatedAt(document.getReceivedAt());
        try {
            tradeRepository.save(document);
        } catch (RestClientResponseException conflict) {
            if (conflict.getStatusCode().value() == 409) {
                return IngestionResult.conflict("Trade ID already exists.");
            }
            throw conflict;
        }
        return IngestionResult.accepted(tradeId);
    }

    /**
     * Kafka path: persists the trade, source hash and durable output intent in one create-only write.
     * The fencing token is recorded for later coordination; CouchDB cannot atomically fence this trade
     * document against the separate idempotency document. A stale same-payload worker can win the first
     * create, but create-only semantics prevent overwrites and the current claimant reconciles that exact
     * message/hash/outbox document. This is not cross-document fencing.
     */
    public IngestionResult ingestKafka(com.capstone.events.model.TradeMessage message, String payloadHash,
                                       long fencingToken, Trade.OutboxIntent outboxIntent,
                                       BooleanSupplier claimIsCurrent) {
        final TradeMessageMapper.TradeIngestionCommand command;
        try {
            command = mapper.toIngestionCommand(message);
        } catch (IllegalArgumentException invalid) {
            return IngestionResult.rejected(invalid.getMessage());
        }
        if (payloadHash == null || payloadHash.isBlank() || outboxIntent == null || claimIsCurrent == null) {
            return IngestionResult.rejected("Kafka ingestion metadata is required.");
        }
        assertCurrent(claimIsCurrent);
        String tradeId = command.trade().tradeId();
        Trade existing = tradeRepository.findById(tradeId);
        if (existing != null) return reconcile(existing, command.messageId(), payloadHash, outboxIntent);

        Trade document = newTrade(command);
        document.setIngestionPayloadHash(payloadHash);
        document.setIngestionFencingToken(fencingToken);
        document.setOutbox(List.of(outboxIntent));
        assertCurrent(claimIsCurrent);
        try {
            tradeRepository.save(document);
            return IngestionResult.accepted(tradeId);
        } catch (RestClientResponseException conflict) {
            if (conflict.getStatusCode().value() != 409) throw conflict;
            // A concurrent create won the trade ID. Re-read by id; never turn the 409 into an update.
            Trade winner = tradeRepository.findById(tradeId);
            return winner == null ? IngestionResult.retry("Trade create conflict could not be reconciled.")
                    : reconcile(winner, command.messageId(), payloadHash, outboxIntent);
        }
    }

    private Trade newTrade(TradeMessageMapper.TradeIngestionCommand command) {
        Trade document = new Trade();
        String tradeId = command.trade().tradeId();
        document.setId(tradeId);
        document.setTradeId(tradeId);
        document.setMessageId(command.messageId());
        document.setCorrelationId(command.correlationId());
        document.setSchemaVersion(command.schemaVersion());
        document.setSourceSystemTradeId(command.trade().sourceSystemTradeId());
        document.setProductType(command.trade().productType());
        document.setContractTradeDetails(command.trade());
        document.setTradeDetails(mapper.toLegacyPayload(command.trade()));
        document.setStatus(TradeStatus.RECEIVED);
        document.setReceivedAt(Instant.now());
        document.setUpdatedAt(document.getReceivedAt());
        return document;
    }

    private static IngestionResult reconcile(Trade existing, String messageId, String payloadHash,
                                              Trade.OutboxIntent intent) {
        boolean sameInput = messageId.equals(existing.getMessageId())
                && payloadHash.equals(existing.getIngestionPayloadHash());
        boolean hasIntent = existing.getOutbox() != null && existing.getOutbox().stream()
                .anyMatch(saved -> intent.getEventId().equals(saved.getEventId()));
        return sameInput && hasIntent ? IngestionResult.recovered(existing.getTradeId())
                : IngestionResult.conflict("Trade ID already exists for a different ingestion.");
    }

    private static void assertCurrent(BooleanSupplier claimIsCurrent) {
        if (!claimIsCurrent.getAsBoolean()) throw new StaleIngestionClaimException();
    }

    public static class StaleIngestionClaimException extends RuntimeException {
        public StaleIngestionClaimException() { super("Idempotency claim is no longer current."); }
    }

    public record IngestionResult(Outcome outcome, String tradeId, String message) {
        public enum Outcome { ACCEPTED, RECOVERED, CONFLICT, REJECTED, RETRY }
        static IngestionResult accepted(String id) { return new IngestionResult(Outcome.ACCEPTED, id, "Trade ingested."); }
        static IngestionResult recovered(String id) { return new IngestionResult(Outcome.RECOVERED, id, "Existing ingestion and outbox recovered."); }
        static IngestionResult retry(String message) { return new IngestionResult(Outcome.RETRY, null, message); }
        static IngestionResult conflict(String message) { return new IngestionResult(Outcome.CONFLICT, null, message); }
        static IngestionResult rejected(String message) { return new IngestionResult(Outcome.REJECTED, null, message); }
    }
}
