package com.capstone.events.model;

import java.time.LocalDate;
import java.util.List;

/**
 * Full body of every trade.* topic (contract §4.1–§4.2).
 * Nested types are declared as records for brevity; use them, or just build
 * a raw JSON string with Jackson if you prefer.
 */
public record TradeMessage(MessageHeader messageHeader, Trade trade) {

    public record Trade(
            String tradeId,
            Integer version,
            String sourceSystemTradeId,
            String productType,
            LocalDate tradeDate,
            LocalDate effectiveDate,
            LocalDate maturityDate,
            List<Party> parties,
            Economics economics,
            NonEconomicTerms nonEconomicTerms
    ) {}

    public record Party(String partyRole, String partyId) {}

    public record Economics(
            java.math.BigDecimal notionalAmount,
            String notionalCurrency,
            String buySell,
            String optionType,
            java.math.BigDecimal strike,
            String underlier,
            java.math.BigDecimal premiumAmount,
            String premiumCurrency
    ) {}

    public record NonEconomicTerms(
            String jurisdiction,
            String confirmationMethod,
            String templateHint
    ) {}
}
