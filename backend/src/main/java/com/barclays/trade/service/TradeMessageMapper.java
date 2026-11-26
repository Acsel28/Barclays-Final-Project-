package com.barclays.trade.service;

import com.barclays.trade.dto.request.TradeRequest;
import com.capstone.events.EventType;
import com.capstone.events.model.TradeMessage;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.math.BigDecimal;
import java.util.Objects;

/** Maps the phase-0 contract at the backend boundary without changing its wire representation. */
@Component
public class TradeMessageMapper {
    private static final String SCHEMA_VERSION = "capstone-fpml-json-1.0";

    private io.micrometer.core.instrument.Timer validationTimer;

    @org.springframework.beans.factory.annotation.Autowired
    void validationMetrics(io.micrometer.core.instrument.MeterRegistry registry) {
        validationTimer = io.micrometer.core.instrument.Timer.builder("trade.processing.validation")
                .minimumExpectedValue(java.time.Duration.ofNanos(1))
                .maximumExpectedValue(java.time.Duration.ofSeconds(1))
                .publishPercentileHistogram().register(registry);
    }

    public TradeIngestionCommand toIngestionCommand(TradeMessage message) {
        if (validationTimer == null) return validateAndMap(message);
        return validationTimer.record(() -> validateAndMap(message));
    }

    private TradeIngestionCommand validateAndMap(TradeMessage message) {
        if (message == null) throw invalid("message", "Message is required.");
        var header = message.messageHeader();
        if (header == null) throw invalid("messageHeader", "Message header is required.");
        if (blank(header.messageId())) throw invalid("messageHeader.messageId", "Message ID is required.");
        if (blank(header.correlationId())) throw invalid("messageHeader.correlationId", "Correlation ID is required.");
        if (header.eventType() == null) throw invalid("messageHeader.eventType", "Event type is required.");
        if (!SCHEMA_VERSION.equals(header.schemaVersion())) throw invalid("messageHeader.schemaVersion", "Unsupported schema version.");
        if (header.createdTimestamp() == null) throw invalid("messageHeader.createdTimestamp", "Creation timestamp is required.");

        var trade = message.trade();
        if (trade == null) throw invalid("trade", "Trade payload is required.");
        if (blank(trade.tradeId())) throw invalid("trade.tradeId", "Trade ID is required.");
        if (trade.version() == null) throw invalid("trade.version", "Trade version is required.");
        if (header.eventType() == EventType.NEW_TRADE && trade.version() != 1) {
            throw invalid("trade.version", "NEW_TRADE version must be 1.");
        }
        if (header.eventType() == EventType.AMEND && trade.version() < 2) {
            throw invalid("trade.version", "AMEND version must be at least 2.");
        }
        if (header.eventType() == EventType.CANCEL && trade.version() < 1) {
            throw invalid("trade.version", "CANCEL version must be at least 1.");
        }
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

    /** Contract equality treats decimal scale as formatting; all significant decimal digits must match. */
    public static boolean sameContractTerms(TradeMessage.Trade left, TradeMessage.Trade right) {
        if (left == right) return true;
        if (left == null || right == null) return false;
        var a = left.economics();
        var b = right.economics();
        boolean sameEconomics = a == b || (a != null && b != null
                && decimalEquals(a.notionalAmount(), b.notionalAmount())
                && Objects.equals(a.notionalCurrency(), b.notionalCurrency())
                && Objects.equals(a.buySell(), b.buySell())
                && Objects.equals(a.optionType(), b.optionType())
                && decimalEquals(a.strike(), b.strike())
                && Objects.equals(a.underlier(), b.underlier())
                && decimalEquals(a.premiumAmount(), b.premiumAmount())
                && Objects.equals(a.premiumCurrency(), b.premiumCurrency()));
        return Objects.equals(left.tradeId(), right.tradeId())
                && Objects.equals(left.version(), right.version())
                && Objects.equals(left.sourceSystemTradeId(), right.sourceSystemTradeId())
                && Objects.equals(left.productType(), right.productType())
                && Objects.equals(left.tradeDate(), right.tradeDate())
                && Objects.equals(left.effectiveDate(), right.effectiveDate())
                && Objects.equals(left.maturityDate(), right.maturityDate())
                && Objects.equals(left.parties(), right.parties())
                && sameEconomics
                && Objects.equals(left.nonEconomicTerms(), right.nonEconomicTerms());
    }

    private static boolean decimalEquals(BigDecimal left, BigDecimal right) {
        return left == right || (left != null && right != null && left.compareTo(right) == 0);
    }
    private static boolean blank(String value) { return value == null || value.isBlank(); }
    private static IllegalArgumentException invalid(String field, String message) {
        return new IllegalArgumentException(field + ": " + message);
    }

    public record TradeIngestionCommand(String messageId, String correlationId, EventType eventType,
                                        String schemaVersion, Instant createdTimestamp,
                                        TradeMessage.Trade trade) {}
}
