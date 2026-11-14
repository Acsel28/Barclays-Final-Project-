package com.barclays.trade.service;

import com.barclays.trade.dto.request.TradeRequest;
import com.capstone.events.model.TradeMessage;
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
        String counterpartyId = request.trade().parties() == null ? null :
                request.trade().parties().stream()
                        .filter(p -> "COUNTERPARTY".equalsIgnoreCase(p.partyRole()))
                        .map(TradeRequest.Party::partyId).findFirst().orElse(null);
        String templateHint = request.trade().nonEconomicTerms() == null
                ? null : request.trade().nonEconomicTerms().templateHint();
        return enrich(request.trade().productType(), counterpartyId, templateHint);
    }

    /** Enriches canonical Kafka terms without projecting any financial fields through legacy Double DTOs. */
    public EnrichmentResult enrichContract(TradeMessage.Trade trade) {
        String counterpartyId = trade.parties() == null ? null :
                trade.parties().stream()
                        .filter(p -> "COUNTERPARTY".equalsIgnoreCase(p.partyRole()))
                        .map(TradeMessage.Party::partyId).findFirst().orElse(null);
        String templateHint = trade.nonEconomicTerms() == null
                ? null : trade.nonEconomicTerms().templateHint();
        return enrich(trade.productType(), counterpartyId, templateHint);
    }

    private EnrichmentResult enrich(String productType, String counterpartyId, String templateHint) {
        List<String> issues = new ArrayList<>();

        if (counterpartyId == null || !VALID_COUNTERPARTIES.contains(counterpartyId)) {
            issues.add("Counterparty reference not found: " + counterpartyId);
        }
        if (!VALID_PRODUCTS.contains(productType.toUpperCase())) {
            issues.add("Product type is not enabled for MVP: " + productType);
        }
        if (templateHint == null || !VALID_TEMPLATES.contains(templateHint)) {
            issues.add("No eligible confirmation template found: " + templateHint);
        }

        return new EnrichmentResult(issues.isEmpty(), counterpartyId, templateHint, issues);
    }

    public record EnrichmentResult(boolean successful, String counterpartyId,
                                   String templateId, List<String> issues) {}
}
