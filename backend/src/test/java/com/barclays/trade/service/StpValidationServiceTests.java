package com.barclays.trade.service;

import com.barclays.trade.dto.request.TradeRequest;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class StpValidationServiceTests {
    private final StpValidationService service = new StpValidationService();

    @Test void restRulesStillRejectUnsuccessfulEnrichmentAndUnknownConfirmation() {
        var enrichmentFailure = service.validate(request("ELECTRONIC"),
                new EnrichmentService.EnrichmentResult(false, "CP", null, List.of("reference missing")));
        var confirmationFailure = service.validate(request("FAX"),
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
                new com.capstone.events.model.TradeMessage.NonEconomicTerms("GENERIC", "FAX", "template"));
        var reject = service.validateContract(nonElectronic, enriched.enrichment());

        assertThat(pass.approved()).isTrue();
        assertThat(pass.reasons()).isEmpty();
        assertThat(reject.approved()).isFalse();
        assertThat(reject.reasons()).containsExactly("Confirmation method is not eligible for automated STP");
        assertThat(enriched.trade().economics().notionalAmount())
                .isEqualByComparingTo("100.000000000000000001");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"ELECTRONIC", "electronic", " PAPER ", "paper"})
    void bothMethodsPassRestAndContractRules(String method) {
        assertThat(service.validate(request(method), new EnrichmentService.EnrichmentResult(true,"CP","template",List.of())).approved()).isTrue();
        var source = TradeStpValidatedOutboxFactoryTests.enriched(true);
        var t = source.trade();
        var trade = new com.capstone.events.model.TradeMessage.Trade(t.tradeId(),t.version(),t.sourceSystemTradeId(),
                t.productType(),t.tradeDate(),t.effectiveDate(),t.maturityDate(),t.parties(),t.economics(),
                new com.capstone.events.model.TradeMessage.NonEconomicTerms("GENERIC",method,"template"));
        assertThat(service.validateContract(trade,source.enrichment()).approved()).isTrue();
    }

    private static TradeRequest request(String confirmationMethod) {
        return new TradeRequest(new TradeRequest.MessageHeader("m", "c", "NEW_TRADE",
                "capstone-fpml-json-1.0", Instant.parse("2026-10-01T10:00:00Z")),
                new TradeRequest.TradePayload("t", "s", "FX_OPTION", LocalDate.now(), LocalDate.now(), null,
                        List.of(), null, new TradeRequest.NonEconomicTerms("GENERIC", confirmationMethod, "template")));
    }
}
