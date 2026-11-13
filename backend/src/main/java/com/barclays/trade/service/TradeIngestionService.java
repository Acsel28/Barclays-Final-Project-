package com.barclays.trade.service;

import com.barclays.trade.enums.TradeStatus;
import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.TradeRepository;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClientResponseException;

import java.time.Instant;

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

    public record IngestionResult(Outcome outcome, String tradeId, String message) {
        public enum Outcome { ACCEPTED, CONFLICT, REJECTED }
        static IngestionResult accepted(String id) { return new IngestionResult(Outcome.ACCEPTED, id, "Trade ingested."); }
        static IngestionResult conflict(String message) { return new IngestionResult(Outcome.CONFLICT, null, message); }
        static IngestionResult rejected(String message) { return new IngestionResult(Outcome.REJECTED, null, message); }
    }
}
