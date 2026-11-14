package com.capstone.events.model;

import java.util.List;

/** Phase-0 trade.enriched body: the original trade contract plus M3 enrichment output. */
public record TradeEnrichedMessage(
        MessageHeader messageHeader,
        TradeMessage.Trade trade,
        Enrichment enrichment
) {
    /** Fields reflect the existing EnrichmentService result; STP eligibility is decided in the next stage. */
    public record Enrichment(
            String counterpartyId,
            String templateId,
            boolean successful,
            List<String> issues
    ) {}
}
