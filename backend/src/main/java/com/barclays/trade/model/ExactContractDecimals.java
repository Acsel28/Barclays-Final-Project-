package com.barclays.trade.model;

import com.capstone.events.model.TradeMessage;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.Map;

/** Stores contract decimals as JSON strings alongside numeric wire-shaped terms for CouchDB fidelity. */
public final class ExactContractDecimals {
    private ExactContractDecimals() {}

    public static Map<String, String> capture(TradeMessage.Trade terms) {
        if (terms == null || terms.economics() == null) return null;
        Map<String, String> values = new LinkedHashMap<>();
        put(values, "economics.notionalAmount", terms.economics().notionalAmount());
        put(values, "economics.strike", terms.economics().strike());
        put(values, "economics.premiumAmount", terms.economics().premiumAmount());
        return values.isEmpty() ? null : values;
    }

    public static TradeMessage.Trade restore(TradeMessage.Trade terms, Map<String, String> values) {
        if (terms == null || terms.economics() == null || values == null || values.isEmpty()) return terms;
        var e = terms.economics();
        var exact = new TradeMessage.Economics(
                decimal(values, "economics.notionalAmount", e.notionalAmount()), e.notionalCurrency(), e.buySell(),
                e.optionType(), decimal(values, "economics.strike", e.strike()), e.underlier(),
                decimal(values, "economics.premiumAmount", e.premiumAmount()), e.premiumCurrency());
        return new TradeMessage.Trade(terms.tradeId(), terms.version(), terms.sourceSystemTradeId(), terms.productType(),
                terms.tradeDate(), terms.effectiveDate(), terms.maturityDate(), terms.parties(), exact,
                terms.nonEconomicTerms());
    }

    private static BigDecimal decimal(Map<String, String> values, String key, BigDecimal fallback) {
        String value = values.get(key);
        return value == null ? fallback : new BigDecimal(value);
    }
    private static void put(Map<String, String> values, String key, BigDecimal value) {
        if (value != null) values.put(key, value.toPlainString());
    }
}
