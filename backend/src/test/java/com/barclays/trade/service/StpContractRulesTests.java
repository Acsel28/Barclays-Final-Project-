package com.barclays.trade.service;

import com.barclays.trade.enums.ExceptionCategory;
import com.capstone.events.EventType;
import com.capstone.events.model.MessageHeader;
import com.capstone.events.model.TradeEnrichedMessage;
import com.capstone.events.model.TradeMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Mirrors the labelled scenarios in dataset/dataset-index.csv that the enrichment stage cannot detect. */
class StpContractRulesTests {
    private final StpContractRules rules = StpContractRules.defaults();
    private final StpValidationService stp = new StpValidationService(rules);

    static final MessageHeader HEADER = header(EventType.NEW_TRADE, "2026-11-19T12:00:00Z");

    static MessageHeader header(EventType type, String created) {
        return new MessageHeader("MSG-1", "CORR-1", type, "capstone-fpml-json-1.0", Instant.parse(created));
    }

    /** The dataset's valid FX option shape. */
    static TradeMessage.Trade valid() {
        return new TradeMessage.Trade("TRD-1", 1, "SRC-1", "FX_OPTION",
                LocalDate.parse("2026-11-19"), LocalDate.parse("2026-11-21"), LocalDate.parse("2027-02-17"),
                List.of(new TradeMessage.Party("BANK", "PTY-BANK-001"),
                        new TradeMessage.Party("COUNTERPARTY", "PTY-CP-101")),
                economics(new BigDecimal("1000000"), "USD", "BUY", "CALL", new BigDecimal("1.085"), "EUR/USD",
                        new BigDecimal("12000"), "USD"),
                new TradeMessage.NonEconomicTerms("GENERIC", "ELECTRONIC", "FX_OPTION_STANDARD"));
    }

    static TradeMessage.Economics economics(BigDecimal notional, String notionalCcy, String buySell, String optionType,
                                            BigDecimal strike, String underlier, BigDecimal premium, String premiumCcy) {
        return new TradeMessage.Economics(notional, notionalCcy, buySell, optionType, strike, underlier, premium, premiumCcy);
    }

    static TradeMessage.Trade withEconomics(UnaryOperator<TradeMessage.Economics> change) {
        var t = valid();
        return new TradeMessage.Trade(t.tradeId(), t.version(), t.sourceSystemTradeId(), t.productType(), t.tradeDate(),
                t.effectiveDate(), t.maturityDate(), t.parties(), change.apply(t.economics()), t.nonEconomicTerms());
    }

    static TradeMessage.Trade withDates(String trade, String effective, String maturity) {
        var t = valid();
        return new TradeMessage.Trade(t.tradeId(), t.version(), t.sourceSystemTradeId(), t.productType(),
                LocalDate.parse(trade), LocalDate.parse(effective), LocalDate.parse(maturity), t.parties(),
                t.economics(), t.nonEconomicTerms());
    }

    static TradeMessage.Trade withTerms(String jurisdiction, String method) {
        var t = valid();
        return new TradeMessage.Trade(t.tradeId(), t.version(), t.sourceSystemTradeId(), t.productType(), t.tradeDate(),
                t.effectiveDate(), t.maturityDate(), t.parties(), t.economics(),
                new TradeMessage.NonEconomicTerms(jurisdiction, method, "FX_OPTION_STANDARD"));
    }

    static TradeMessage.Trade withBank(String bankId) {
        var t = valid();
        return new TradeMessage.Trade(t.tradeId(), t.version(), t.sourceSystemTradeId(), t.productType(), t.tradeDate(),
                t.effectiveDate(), t.maturityDate(), List.of(new TradeMessage.Party("BANK", bankId),
                new TradeMessage.Party("COUNTERPARTY", "PTY-CP-101")), t.economics(), t.nonEconomicTerms());
    }

    static Stream<Arguments> scenarios() {
        return Stream.of(
                Arguments.of("missing notional", HEADER, withEconomics(x -> economics(null, x.notionalCurrency(), x.buySell(),
                        x.optionType(), x.strike(), x.underlier(), x.premiumAmount(), x.premiumCurrency())),
                        ExceptionCategory.MISSING_ECONOMIC_DATA),
                Arguments.of("missing premium", HEADER, withEconomics(x -> economics(x.notionalAmount(), x.notionalCurrency(),
                        x.buySell(), x.optionType(), x.strike(), x.underlier(), null, x.premiumCurrency())),
                        ExceptionCategory.MISSING_ECONOMIC_DATA),
                Arguments.of("missing notional currency", HEADER, withEconomics(x -> economics(x.notionalAmount(), null,
                        x.buySell(), x.optionType(), x.strike(), x.underlier(), x.premiumAmount(), x.premiumCurrency())),
                        ExceptionCategory.MISSING_ECONOMIC_DATA),
                Arguments.of("missing premium currency", HEADER, withEconomics(x -> economics(x.notionalAmount(),
                        x.notionalCurrency(), x.buySell(), x.optionType(), x.strike(), x.underlier(), x.premiumAmount(), null)),
                        ExceptionCategory.MISSING_ECONOMIC_DATA),
                Arguments.of("missing strike", HEADER, withEconomics(x -> economics(x.notionalAmount(), x.notionalCurrency(),
                        x.buySell(), x.optionType(), null, x.underlier(), x.premiumAmount(), x.premiumCurrency())),
                        ExceptionCategory.MISSING_ECONOMIC_DATA),
                Arguments.of("stale trade date", HEADER, withDates("2025-01-01", "2026-11-21", "2027-02-17"),
                        ExceptionCategory.PROCESSING_DELAY),
                Arguments.of("late effective date", HEADER, withDates("2026-11-19", "2027-12-01", "2027-06-01"),
                        ExceptionCategory.PROCESSING_DELAY),
                Arguments.of("stale created timestamp", header(EventType.NEW_TRADE, "2025-01-01T00:00:00Z"), valid(),
                        ExceptionCategory.PROCESSING_DELAY),
                Arguments.of("unknown bank", HEADER, withBank("PTY-UNKNOWN-BANK"),
                        ExceptionCategory.MISSING_STATIC_REFERENCE_DATA),
                Arguments.of("unsupported jurisdiction", HEADER, withTerms("UNSUPPORTED_JURISDICTION", "ELECTRONIC"),
                        ExceptionCategory.DOCUMENTATION_ISSUE),
                Arguments.of("missing jurisdiction", HEADER, withTerms(null, "ELECTRONIC"),
                        ExceptionCategory.DOCUMENTATION_ISSUE),
                Arguments.of("missing confirmation method", HEADER, withTerms("GENERIC", null),
                        ExceptionCategory.DOCUMENTATION_ISSUE),
                Arguments.of("unsupported option type", HEADER, withEconomics(x -> economics(x.notionalAmount(),
                        x.notionalCurrency(), x.buySell(), "UNSUPPORTED", x.strike(), x.underlier(), x.premiumAmount(),
                        x.premiumCurrency())), ExceptionCategory.BUSINESS_RULE_FAILURE),
                Arguments.of("mismatched underlier", HEADER, withEconomics(x -> economics(x.notionalAmount(),
                        x.notionalCurrency(), x.buySell(), x.optionType(), x.strike(), "USD/JPY", x.premiumAmount(),
                        x.premiumCurrency())), ExceptionCategory.COUNTERPARTY_MATCHING_DISPUTE),
                Arguments.of("premium currency outside pair", HEADER, withEconomics(x -> economics(x.notionalAmount(),
                        x.notionalCurrency(), x.buySell(), x.optionType(), x.strike(), x.underlier(), x.premiumAmount(), "JPY")),
                        ExceptionCategory.COUNTERPARTY_MATCHING_DISPUTE),
                Arguments.of("maturity before trade", HEADER, withDates("2026-11-19", "2026-11-21", "2020-01-01"),
                        ExceptionCategory.INVALID_TRADE_DATA),
                Arguments.of("negative strike", HEADER, withEconomics(x -> economics(x.notionalAmount(), x.notionalCurrency(),
                        x.buySell(), x.optionType(), new BigDecimal("-1.0"), x.underlier(), x.premiumAmount(),
                        x.premiumCurrency())), ExceptionCategory.INVALID_TRADE_DATA),
                Arguments.of("negative notional", HEADER, withEconomics(x -> economics(new BigDecimal("-100000.00"),
                        x.notionalCurrency(), x.buySell(), x.optionType(), x.strike(), x.underlier(), x.premiumAmount(),
                        x.premiumCurrency())), ExceptionCategory.INVALID_TRADE_DATA),
                Arguments.of("invalid currency", HEADER, withEconomics(x -> economics(x.notionalAmount(), "ZZZ",
                        x.buySell(), x.optionType(), x.strike(), x.underlier(), x.premiumAmount(), x.premiumCurrency())),
                        ExceptionCategory.CURRENCY_AMOUNT_DISCREPANCY),
                Arguments.of("zero premium", HEADER, withEconomics(x -> economics(x.notionalAmount(), x.notionalCurrency(),
                        x.buySell(), x.optionType(), x.strike(), x.underlier(), BigDecimal.ZERO, x.premiumCurrency())),
                        ExceptionCategory.CURRENCY_AMOUNT_DISCREPANCY),
                Arguments.of("premium currency differs within pair", HEADER, withEconomics(x -> economics(x.notionalAmount(),
                        x.notionalCurrency(), x.buySell(), x.optionType(), x.strike(), x.underlier(), x.premiumAmount(), "EUR")),
                        ExceptionCategory.CURRENCY_AMOUNT_DISCREPANCY));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    void failsStpAndClassifiesLikeTheLabelledDataset(String name, MessageHeader header, TradeMessage.Trade trade,
                                                     ExceptionCategory expected) {
        var result = stp.validateContract(header, trade, enrichedOk());

        assertThat(result.approved()).as(name).isFalse();
        assertThat(ExceptionService.classify(result.reasons()).category()).as(name + " " + result.reasons())
                .isEqualTo(expected);
    }

    @Test void validDatasetTradePasses() {
        assertThat(rules.evaluate(HEADER, valid())).isEmpty();
        assertThat(stp.validateContract(HEADER, valid(), enrichedOk()).approved()).isTrue();
    }

    @Test void resultIsDeterministicForRedelivery() {
        var trade = withDates("2025-01-01", "2026-11-21", "2027-02-17");
        assertThat(rules.evaluate(HEADER, trade)).isEqualTo(rules.evaluate(HEADER, trade));
    }

    @Test void cancellationSkipsEconomicRules() {
        var cancel = header(EventType.CANCEL, "2026-11-19T12:00:00Z");
        var stripped = withEconomics(x -> economics(null, null, null, null, null, null, null, null));
        assertThat(rules.evaluate(cancel, stripped)).isEmpty();
    }

    @Test void enrichmentAndContractReasonsAreReportedTogether() {
        var failed = new TradeEnrichedMessage.Enrichment("PTY-X", "FX_OPTION_STANDARD", false,
                List.of("Counterparty reference not found"));
        var trade = withEconomics(x -> economics(null, x.notionalCurrency(), x.buySell(), x.optionType(), x.strike(),
                x.underlier(), x.premiumAmount(), x.premiumCurrency()));

        assertThat(stp.validateContract(HEADER, trade, failed).reasons())
                .containsExactly("Counterparty reference not found", "notionalAmount is missing");
    }

    @Test void sanctionsFlagFromEnrichmentIsAComplianceReview() {
        assertThat(ExceptionService.classify(List.of(
                "Counterparty reference not found or disabled: sanctions review flag")).category())
                .isEqualTo(ExceptionCategory.COMPLIANCE_REVIEW);
    }

    @Test void rejectsMalformedStrikeRangeConfiguration() {
        assertThatThrownBy(() -> StpContractRules.parseRanges("EUR/USD=2"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> StpContractRules.parseRanges("EUR/USD=2:1"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    static TradeEnrichedMessage.Enrichment enrichedOk() {
        return new TradeEnrichedMessage.Enrichment("PTY-CP-101", "FX_OPTION_STANDARD", true, List.of());
    }
}
