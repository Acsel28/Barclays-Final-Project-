package com.barclays.trade.service;

import com.barclays.trade.dto.request.TradeRequest;
import org.springframework.stereotype.Service;
import java.util.List;

@Service
public class StpValidationService {
    public StpResult validate(TradeRequest request, EnrichmentService.EnrichmentResult enrichment) {
        if (!enrichment.successful()) {
            return new StpResult(false, enrichment.issues());
        }
        if (request.trade().nonEconomicTerms() == null
                || !"ELECTRONIC".equalsIgnoreCase(request.trade().nonEconomicTerms().confirmationMethod())) {
            return new StpResult(false, List.of("Confirmation method is not eligible for automated STP"));
        }
        return new StpResult(true, List.of());
    }

    public record StpResult(boolean approved, List<String> reasons) {}
}
