package com.barclays.trade.service;

import com.barclays.trade.dto.request.TradeRequest;
import com.capstone.events.model.TradeEnrichedMessage;
import com.capstone.events.model.TradeMessage;
import org.springframework.stereotype.Service;
import java.util.List;

@Service
public class StpValidationService {
    public StpResult validate(TradeRequest request, EnrichmentService.EnrichmentResult enrichment) {
        var terms = request.trade().nonEconomicTerms();
        return validate(terms == null ? null : terms.confirmationMethod(), enrichment.successful(), enrichment.issues());
    }

    /** Uses the same STP rules for the Kafka stage without projecting contract terms through REST DTOs. */
    public StpResult validateContract(TradeMessage.Trade trade, TradeEnrichedMessage.Enrichment enrichment) {
        var terms = trade.nonEconomicTerms();
        return validate(terms == null ? null : terms.confirmationMethod(), enrichment.successful(), enrichment.issues());
    }

    private StpResult validate(String confirmationMethod, boolean enrichmentSuccessful,
                               List<String> enrichmentIssues) {
        if (!enrichmentSuccessful) return new StpResult(false, enrichmentIssues);
        if (!"ELECTRONIC".equalsIgnoreCase(confirmationMethod)) {
            return new StpResult(false, List.of("Confirmation method is not eligible for automated STP"));
        }
        return new StpResult(true, List.of());
    }

    public record StpResult(boolean approved, List<String> reasons) {}
}
