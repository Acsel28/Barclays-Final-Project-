package com.barclays.trade.service;

import com.barclays.trade.dto.request.TradeRequest;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class StpValidationServiceTests {
    private final StpValidationService service = new StpValidationService();

    @Test void restRulesStillRejectUnsuccessfulEnrichmentAndNonElectronicConfirmation() {
        var enrichmentFailure = service.validate(request("ELECTRONIC"),
                new EnrichmentService.EnrichmentResult(false, "CP", null, List.of("reference missing")));
        var confirmationFailure = service.validate(request("PAPER"),
                new EnrichmentService.EnrichmentResult(true, "CP", "template", List.of()));

        assertThat(enrichmentFailure.approved()).isFalse();
        assertThat(enrichmentFailure.reasons()).containsExactly("reference missing");
        assertThat(confirmationFailure.approved()).isFalse();
        assertThat(confirmationFailure.reasons()).containsExactly(
                "Confirmation method is not eligible for automated STP");
    }

    @Test void contractRulesUseEnrichmentOutcomeAndConfirmationMethodWithoutLegacyMapping() {
        var enriched = TradeStpValidatedOutboxFactoryTests.enriched(true);
        var pass = service.validateContract(enriched.trade(), enriched.enrichment());
        var nonElectronic = new com.capstone.events.model.TradeMessage.Trade(
                enriched.trade().tradeId(), enriched.trade().version(), enriched.trade().sourceSystemTradeId(),
                enriched.trade().productType(), enriched.trade().tradeDate(), enriched.trade().effectiveDate(),
                enriched.trade().maturityDate(), enriched.trade().parties(), enriched.trade().economics(),
                new com.capstone.events.model.TradeMessage.NonEconomicTerms("GENERIC", "PAPER", "template"));
        var reject = service.validateContract(nonElectronic, enriched.enrichment());

        assertThat(pass.approved()).isTrue();
        assertThat(pass.reasons()).isEmpty();
        assertThat(reject.approved()).isFalse();
        assertThat(reject.reasons()).containsExactly("Confirmation method is not eligible for automated STP");
        assertThat(enriched.trade().economics().notionalAmount())
                .isEqualByComparingTo("100.000000000000000001");
    }

    private static TradeRequest request(String confirmationMethod) {
        return new TradeRequest(new TradeRequest.MessageHeader("m", "c", "NEW_TRADE",
                "capstone-fpml-json-1.0", Instant.parse("2026-10-01T10:00:00Z")),
                new TradeRequest.TradePayload("t", "s", "FX_OPTION", LocalDate.now(), LocalDate.now(), null,
                        List.of(), null, new TradeRequest.NonEconomicTerms("GENERIC", confirmationMethod, "template")));
    }
}
