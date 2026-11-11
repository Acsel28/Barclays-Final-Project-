package com.barclays.trade.service;

import com.barclays.trade.dto.request.TradeRequest;
import org.springframework.stereotype.Service;
import java.util.ArrayList;
import java.util.List;

@Service
public class ValidationService {

    public List<String> validateBusinessFields(TradeRequest request) {
        List<String> issues = new ArrayList<>();
        TradeRequest.TradePayload trade = request.trade();
        TradeRequest.Economics economics = trade.economics();

        if (economics.notionalAmount() != null && !Double.isFinite(economics.notionalAmount()))
            issues.add("notionalAmount must be finite");
        if (economics.strike() != null && !Double.isFinite(economics.strike())) issues.add("strike must be finite");
        if (economics.premiumAmount() != null && (!Double.isFinite(economics.premiumAmount()) || economics.premiumAmount() < 0))
            issues.add("premiumAmount must be finite and nonnegative");
        if (!isBlank(economics.notionalCurrency())) {
            try { java.util.Currency.getInstance(economics.notionalCurrency()); }
            catch (IllegalArgumentException invalid) { issues.add("notional currency code is invalid"); }
        }
        if (!isBlank(economics.buySell()) && !List.of("BUY","SELL").contains(economics.buySell()))
            issues.add("buySell must be BUY or SELL");
        if (!isBlank(economics.optionType()) && !List.of("CALL","PUT").contains(economics.optionType()))
            issues.add("optionType must be CALL or PUT");
        if (trade.tradeDate() == null) issues.add("tradeDate is missing");
        if (trade.effectiveDate() == null) issues.add("effectiveDate is missing");
        if (trade.maturityDate() == null) issues.add("maturityDate is missing");
        if (trade.parties() == null || trade.parties().isEmpty()) {
            issues.add("At least one party is required");
        } else {
            boolean hasBank = trade.parties().stream().anyMatch(p -> "BANK".equalsIgnoreCase(p.partyRole()));
            boolean hasCounterparty = trade.parties().stream().anyMatch(p -> "COUNTERPARTY".equalsIgnoreCase(p.partyRole()));
            if (!hasBank) issues.add("BANK party is missing");
            if (!hasCounterparty) issues.add("COUNTERPARTY party is missing");
        }

        if (economics.notionalAmount() == null || economics.notionalAmount() <= 0) {
            issues.add("notionalAmount must be greater than zero");
        }
        if (isBlank(economics.notionalCurrency())) issues.add("notionalCurrency is missing");
        if (isBlank(economics.buySell())) issues.add("buySell is missing");

        if ("FX_OPTION".equalsIgnoreCase(trade.productType())) {
            if (economics.strike() == null || economics.strike() <= 0) issues.add("strike is required for FX_OPTION");
            if (isBlank(economics.optionType())) issues.add("optionType is required for FX_OPTION");
            if (isBlank(economics.underlier())) issues.add("underlier is required for FX_OPTION");
        }
        if (trade.tradeDate() != null && trade.effectiveDate() != null
                && trade.effectiveDate().isBefore(trade.tradeDate())) {
            issues.add("effectiveDate cannot be before tradeDate");
        }
        if (trade.effectiveDate() != null && trade.maturityDate() != null
                && trade.maturityDate().isBefore(trade.effectiveDate())) {
            issues.add("maturityDate cannot be before effectiveDate");
        }
        return issues;
    }

    private boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
