package com.barclays.trade.model;

import com.barclays.trade.dto.request.TradeRequest;
import com.capstone.events.EventType;
import com.capstone.events.model.MessageHeader;
import com.capstone.events.model.TradeMessage;
import com.capstone.events.model.TradeStpValidatedMessage;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {
        "app.couchdb.username=test-user",
        "app.couchdb.password=test-password"
})
class TradeContractTermsJsonTests {
    @Autowired
    private tools.jackson.databind.ObjectMapper objectMapper;

    @Test
    void kafkaTradeRoundTripPreservesContractDecimalsAndCanonicalSource() throws Exception {
        var terms = contractTerms();
        var kafkaTrade = new Trade();
        kafkaTrade.setId("TRD-KAFKA");
        kafkaTrade.setTradeId("TRD-KAFKA");
        kafkaTrade.setContractTradeDetails(terms);
        kafkaTrade.setTradeDetails(new TradeRequest.TradePayload("TRD-KAFKA", "SRC", "FX_OPTION",
                terms.tradeDate(), terms.effectiveDate(), terms.maturityDate(), List.of(),
                new TradeRequest.Economics(terms.economics().notionalAmount().doubleValue(), "USD", "BUY",
                        "CALL", 1.085d, "EUR/USD", 12d, "USD"), null));

        String json = objectMapper.writeValueAsString(kafkaTrade);
        Trade roundTrip = objectMapper.readValue(json, Trade.class);

        assertThat(roundTrip.getContractTradeDetails().economics().notionalAmount())
                .isEqualByComparingTo("12345678901234567890.123456789");
        assertThat(roundTrip.getContractTradeDetails().economics().strike()).isEqualByComparingTo("1.085");
        assertThat(roundTrip.canonicalTerms().source()).isEqualTo(Trade.TradeTermsSource.CONTRACT);
        assertThat(roundTrip.canonicalTerms().contractTerms().economics().notionalAmount())
                .isEqualByComparingTo("12345678901234567890.123456789");
        assertThat(roundTrip.canonicalTerms().contractTerms().economics().notionalAmount().toPlainString())
                .isEqualTo("12345678901234567890.123456789");
        assertThat(roundTrip.canonicalTerms().legacyTerms()).isNull();
    }

    @Test
    void legacyRestTradeUsesTradeDetailsAsCanonicalAndOmitsNullContractField() throws Exception {
        var legacy = new Trade();
        legacy.setId("TRD-REST");
        legacy.setTradeId("TRD-REST");
        var details = new TradeRequest.TradePayload("TRD-REST", "SRC", "FX_OPTION", null, null, null,
                null, new TradeRequest.Economics(10.5d, "USD", "BUY", null, null, null, null, null), null);
        legacy.setTradeDetails(details);

        String json = objectMapper.writeValueAsString(legacy);

        assertThat(objectMapper.readTree(json).has("contractTradeDetails")).isFalse();
        assertThat(objectMapper.readTree(json).has("contractFinancialDecimals")).isFalse();
        assertThat(objectMapper.readTree(json).has("enrichmentFencingToken")).isFalse();
        assertThat(objectMapper.readTree(json).has("enrichmentPayloadHash")).isFalse();
        assertThat(legacy.canonicalTerms().source()).isEqualTo(Trade.TradeTermsSource.LEGACY_REST);
        assertThat(legacy.canonicalTerms().legacyTerms()).isSameAs(details);
        assertThat(legacy.canonicalTerms().contractTerms()).isNull();
    }

    @Test
    void olderCouchDocumentWithoutContractFieldDeserializesAsLegacy() throws Exception {
        String oldDocument = """
                {"_id":"TRD-OLD","documentType":"trades","tradeId":"TRD-OLD",
                 "tradeDetails":{"tradeId":"TRD-OLD","productType":"FX_OPTION",
                   "economics":{"notionalAmount":10.5,"notionalCurrency":"USD"}}}
                """;

        Trade legacy = objectMapper.readValue(oldDocument, Trade.class);

        assertThat(legacy.getContractTradeDetails()).isNull();
        assertThat(legacy.getTradeDetails()).isNotNull();
        assertThat(legacy.canonicalTerms().source()).isEqualTo(Trade.TradeTermsSource.LEGACY_REST);
        assertThat(legacy.canonicalTerms().legacyTerms().economics().notionalAmount()).isEqualTo(10.5d);
    }

    @Test
    void confirmationSnapshotRoundTripRetainsExactContractDecimalShadow() throws Exception {
        Confirmation confirmation = new Confirmation();
        confirmation.setContractTermsSnapshot(contractTerms());
        String json = objectMapper.writeValueAsString(confirmation);

        Confirmation roundTrip = objectMapper.readValue(json, Confirmation.class);

        assertThat(roundTrip.getContractTermsSnapshot().economics().notionalAmount().toPlainString())
                .isEqualTo("12345678901234567890.123456789");
        assertThat(roundTrip.getContractFinancialDecimals().get("economics.notionalAmount"))
                .isEqualTo("12345678901234567890.123456789");
    }

    @Test
    void stpValidatedJsonMatchesPhase0ResultShapeAndPreservesContractDecimals() throws Exception {
        var header = new MessageHeader("MSG-1", "CORR-1", EventType.NEW_TRADE,
                "capstone-fpml-json-1.0", Instant.parse("2026-01-15T10:30:00Z"));
        var message = new TradeStpValidatedMessage(header, contractTerms(),
                new TradeStpValidatedMessage.StpResult(TradeStpValidatedMessage.Status.FAIL,
                        List.of(new TradeStpValidatedMessage.Reason("STP_VALIDATION_FAILED", "template unavailable"))));

        String serialized = objectMapper.writeValueAsString(message);
        var json = objectMapper.readTree(serialized);

        assertThat(json.has("messageHeader")).isTrue();
        assertThat(json.has("trade")).isTrue();
        assertThat(json.has("stpResult")).isTrue();
        assertThat(json.has("stpValidation")).isFalse();
        assertThat(json.has("enrichment")).isFalse();
        assertThat(json.get("stpResult").get("status").asString()).isEqualTo("FAIL");
        assertThat(json.get("stpResult").get("reasons").get(0).get("code").asString())
                .isEqualTo("STP_VALIDATION_FAILED");
        assertThat(json.get("stpResult").get("reasons").get(0).get("message").asString())
                .isEqualTo("template unavailable");
        assertThat(serialized).contains("\"notionalAmount\":12345678901234567890.123456789");
    }

    private static TradeMessage.Trade contractTerms() {
        return new TradeMessage.Trade("TRD-KAFKA", 1, "SRC", "FX_OPTION",
                LocalDate.parse("2026-01-15"), LocalDate.parse("2026-01-17"), LocalDate.parse("2026-04-17"),
                List.of(new TradeMessage.Party("BANK", "PTY-BANK-001")),
                new TradeMessage.Economics(new BigDecimal("12345678901234567890.123456789"), "USD",
                        "BUY", "CALL", new BigDecimal("1.085"), "EUR/USD", new BigDecimal("12.00"), "USD"),
                new TradeMessage.NonEconomicTerms("GENERIC", "ELECTRONIC", "FX_OPTION_STANDARD"));
    }
}
