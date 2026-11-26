package com.barclays.trade.service;

import com.barclays.trade.dto.request.TradeRequest;
import com.capstone.events.model.MessageHeader;
import com.capstone.events.model.TradeEnrichedMessage;
import com.capstone.events.model.TradeMessage;
import org.springframework.stereotype.Service;
import java.util.List;

@Service
public class StpValidationService {
    private final StpContractRules contractRules;

    /** REST-only use and unit tests; the Kafka path is wired with the configured rules below. */
    public StpValidationService() { this(StpContractRules.defaults()); }

    @org.springframework.beans.factory.annotation.Autowired
    public StpValidationService(StpContractRules contractRules) { this.contractRules = contractRules; }

    /** REST path: field checks already ran in {@link ValidationService} before enrichment. */
    public StpResult validate(TradeRequest request, EnrichmentService.EnrichmentResult enrichment) {
        var terms = request.trade().nonEconomicTerms();
        return validate(terms == null ? null : terms.confirmationMethod(), enrichment.successful(),
                enrichment.issues(), List.of());
    }

    /** Kafka path without header context; event-age rules are skipped. */
    public StpResult validateContract(TradeMessage.Trade trade, TradeEnrichedMessage.Enrichment enrichment) {
        return validateContract(null, trade, enrichment);
    }

    /**
     * Kafka path: enrichment outcome, contract field rules and confirmation-method eligibility.
     * All failed checks are reported together so the exception carries the full evidence.
     */
    public StpResult validateContract(MessageHeader header, TradeMessage.Trade trade,
                                      TradeEnrichedMessage.Enrichment enrichment) {
        var terms = trade == null ? null : trade.nonEconomicTerms();
        return validate(terms == null ? null : terms.confirmationMethod(), enrichment.successful(),
                enrichment.issues(), contractRules.evaluate(header, trade));
    }

    private StpResult validate(String confirmationMethod, boolean enrichmentSuccessful,
                               List<String> enrichmentIssues, List<String> contractIssues) {
        List<String> reasons = new java.util.ArrayList<>();
        if (!enrichmentSuccessful) {
            reasons.addAll(enrichmentIssues == null || enrichmentIssues.isEmpty()
                    ? List.of("Enrichment did not succeed") : enrichmentIssues);
        }
        reasons.addAll(contractIssues);
        // A missing method is already reported by the contract rules as a documentation gap.
        boolean methodMissing = confirmationMethod == null || confirmationMethod.isBlank();
        if (!java.util.Set.of("ELECTRONIC", "PAPER").contains(confirmationMethod == null ? "" : confirmationMethod.trim().toUpperCase(java.util.Locale.ROOT)) && !(methodMissing && !contractIssues.isEmpty())) {
            reasons.add("Confirmation method is not eligible for automated STP");
        }
        return reasons.isEmpty() ? new StpResult(true, List.of()) : new StpResult(false, List.copyOf(reasons));
    }

    public record StpResult(boolean approved, List<String> reasons) {}
}
