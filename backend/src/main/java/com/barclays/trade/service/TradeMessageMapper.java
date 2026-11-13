package com.barclays.trade.service;

import com.barclays.trade.dto.request.TradeRequest;
import com.capstone.events.EventType;
import com.capstone.events.model.TradeMessage;
import org.springframework.stereotype.Component;

import java.time.Instant;

/** Maps the phase-0 contract at the backend boundary without changing its wire representation. */
@Component
public class TradeMessageMapper {
    private static final String SCHEMA_VERSION = "capstone-fpml-json-1.0";

    public TradeIngestionCommand toIngestionCommand(TradeMessage message) {
        if (message == null) throw invalid("message", "Message is required.");
        var header = message.messageHeader();
        if (header == null) throw invalid("messageHeader", "Message header is required.");
        if (blank(header.messageId())) throw invalid("messageHeader.messageId", "Message ID is required.");
        if (blank(header.correlationId())) throw invalid("messageHeader.correlationId", "Correlation ID is required.");
        if (header.eventType() != EventType.NEW_TRADE) throw invalid("messageHeader.eventType", "Ingestion accepts NEW_TRADE only.");
        if (!SCHEMA_VERSION.equals(header.schemaVersion())) throw invalid("messageHeader.schemaVersion", "Unsupported schema version.");
        if (header.createdTimestamp() == null) throw invalid("messageHeader.createdTimestamp", "Creation timestamp is required.");

        var trade = message.trade();
        if (trade == null) throw invalid("trade", "Trade payload is required.");
        if (blank(trade.tradeId())) throw invalid("trade.tradeId", "Trade ID is required.");
        if (trade.version() == null) throw invalid("trade.version", "Trade version is required.");
        if (trade.version() != 1) throw invalid("trade.version", "NEW_TRADE version must be 1.");
        if (blank(trade.productType())) throw invalid("trade.productType", "Product type is required.");
        if (trade.economics() == null) throw invalid("trade.economics", "Economics object is required.");
        if (trade.parties() != null && trade.parties().stream().anyMatch(java.util.Objects::isNull)) {
            throw invalid("trade.parties", "Party entries cannot be null.");
        }

        return new TradeIngestionCommand(header.messageId(), header.correlationId(),
                header.eventType(), header.schemaVersion(), header.createdTimestamp(), trade);
    }

    /** Compatibility projection for existing readers; exact contract decimals stay in contractTradeDetails. */
    public TradeRequest.TradePayload toLegacyPayload(TradeMessage.Trade trade) {
        var parties = trade.parties() == null ? null : trade.parties().stream()
                .map(p -> new TradeRequest.Party(p.partyRole(), p.partyId())).toList();
        var economics = trade.economics() == null ? null : new TradeRequest.Economics(
                asDouble(trade.economics().notionalAmount()), trade.economics().notionalCurrency(),
                trade.economics().buySell(), trade.economics().optionType(), asDouble(trade.economics().strike()),
                trade.economics().underlier(), asDouble(trade.economics().premiumAmount()),
                trade.economics().premiumCurrency());
        var terms = trade.nonEconomicTerms() == null ? null : new TradeRequest.NonEconomicTerms(
                trade.nonEconomicTerms().jurisdiction(), trade.nonEconomicTerms().confirmationMethod(),
                trade.nonEconomicTerms().templateHint());
        return new TradeRequest.TradePayload(trade.tradeId(), trade.sourceSystemTradeId(), trade.productType(),
                trade.tradeDate(), trade.effectiveDate(), trade.maturityDate(), parties, economics, terms);
    }

    private static Double asDouble(java.math.BigDecimal value) { return value == null ? null : value.doubleValue(); }
    private static boolean blank(String value) { return value == null || value.isBlank(); }
    private static IllegalArgumentException invalid(String field, String message) {
        return new IllegalArgumentException(field + ": " + message);
    }

    public record TradeIngestionCommand(String messageId, String correlationId, EventType eventType,
                                        String schemaVersion, Instant createdTimestamp,
                                        TradeMessage.Trade trade) {}
}
