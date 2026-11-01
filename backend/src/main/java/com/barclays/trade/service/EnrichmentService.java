package com.barclays.trade.service;

import com.barclays.trade.dto.request.TradeRequest;
import org.springframework.stereotype.Service;
import java.util.ArrayList;
import java.util.List;

@Service
public class EnrichmentService {

    // MVP mock reference data. Replace with CouchDB reference-data lookups in the next iteration.
    private static final List<String> VALID_COUNTERPARTIES = List.of("PTY-CP-101", "PTY-CP-102", "PTY-CP-103");
    private static final List<String> VALID_PRODUCTS = List.of("FX_OPTION");
    private static final List<String> VALID_TEMPLATES = List.of("FX_OPTION_STANDARD");

    public EnrichmentResult enrich(TradeRequest request) {
        List<String> issues = new ArrayList<>();
        String counterpartyId = request.trade().parties() == null ? null :
                request.trade().parties().stream()
                        .filter(p -> "COUNTERPARTY".equalsIgnoreCase(p.partyRole()))
                        .map(TradeRequest.Party::partyId).findFirst().orElse(null);

        if (counterpartyId == null || !VALID_COUNTERPARTIES.contains(counterpartyId)) {
            issues.add("Counterparty reference not found: " + counterpartyId);
        }
        if (!VALID_PRODUCTS.contains(request.trade().productType().toUpperCase())) {
            issues.add("Product type is not enabled for MVP: " + request.trade().productType());
        }

        String templateHint = request.trade().nonEconomicTerms() == null
                ? null : request.trade().nonEconomicTerms().templateHint();
        if (templateHint == null || !VALID_TEMPLATES.contains(templateHint)) {
            issues.add("No eligible confirmation template found: " + templateHint);
        }

        return new EnrichmentResult(issues.isEmpty(), counterpartyId, templateHint, issues);
    }

    public record EnrichmentResult(boolean successful, String counterpartyId,
                                   String templateId, List<String> issues) {}
}
