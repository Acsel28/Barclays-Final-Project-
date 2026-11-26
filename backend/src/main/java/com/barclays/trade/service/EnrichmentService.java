package com.barclays.trade.service;

import com.barclays.trade.dto.request.TradeRequest;
import com.capstone.events.model.TradeMessage;
import org.springframework.stereotype.Service;
import java.util.ArrayList;
import java.util.List;

@Service
public class EnrichmentService {

    private final com.barclays.trade.repository.ReferenceDataRepository references;

    public EnrichmentService(com.barclays.trade.repository.ReferenceDataRepository references) {
        this.references = references;
    }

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

        try {
            String product = productType == null ? null : productType.toUpperCase(java.util.Locale.ROOT);
            var snapshot = references.findByIds(counterpartyId, product, templateHint);
            var counterparty = snapshot.get(counterpartyId);
            if (!enabled(counterparty, "counterparty")) {
                issues.add("Counterparty reference not found or disabled: " + counterpartyId);
            }
            var supportedProduct = snapshot.get(product);
            if (!enabled(supportedProduct, "product") || !"FX_OPTION".equals(supportedProduct.getProductType())) {
                issues.add("Product type is not enabled for MVP: " + productType);
            }
            var template = snapshot.get(templateHint);
            if (!enabled(template, "confirmation_template") || !java.util.Objects.equals(product, template.getProductType())) {
                issues.add("No eligible confirmation template found: " + templateHint);
            }
        } catch (org.springframework.web.client.RestClientException unavailable) {
            throw new TransientIngestionException("CouchDB reference-data lookup failed.", unavailable,
                    com.capstone.events.Stages.ENRICHMENT);
        }

        return new EnrichmentResult(issues.isEmpty(), counterpartyId, templateHint, issues);
    }

    private static boolean enabled(com.barclays.trade.repository.ReferenceDataRepository.Reference reference,
                                   String type) {
        return reference != null && reference.isActive() && type.equals(reference.getDocumentType());
    }

    public record EnrichmentResult(boolean successful, String counterpartyId,
                                   String templateId, List<String> issues) {}
}
