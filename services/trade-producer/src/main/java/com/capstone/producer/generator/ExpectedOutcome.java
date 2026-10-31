package com.capstone.producer.generator;

/** The row written to expected_outcomes.csv. */
public record ExpectedOutcome(
        String messageId,
        String tradeId,
        Scenario scenario,
        String expectedOutcome,         // STP | EXCEPTION | DLQ | STP_THEN_DUPLICATE_IGNORED | DEMO_ONLY
        String expectedExceptionCategory, // null if not EXCEPTION
        String notes
) {
    public static ExpectedOutcome of(GeneratedRecord r) {
        return switch (r.scenario()) {
            case VALID -> new ExpectedOutcome(r.messageId(), r.tradeId(), r.scenario(),
                    "STP", null, "");
            case DELAYED -> new ExpectedOutcome(r.messageId(), r.tradeId(), r.scenario(),
                    "STP", null, "old createdTimestamp -> SLA risk");
            case MISSING_ECONOMIC -> new ExpectedOutcome(r.messageId(), r.tradeId(), r.scenario(),
                    "EXCEPTION", "MISSING_ECONOMIC_DATA", "");
            case UNKNOWN_REFERENCE -> new ExpectedOutcome(r.messageId(), r.tradeId(), r.scenario(),
                    "EXCEPTION", "MISSING_REFERENCE_DATA", "");
            case NO_TEMPLATE -> new ExpectedOutcome(r.messageId(), r.tradeId(), r.scenario(),
                    "EXCEPTION", "TEMPLATE_ISSUE", "");
            case INELIGIBLE -> new ExpectedOutcome(r.messageId(), r.tradeId(), r.scenario(),
                    "EXCEPTION", "BUSINESS_RULE_FAILURE", "");
            case ECONOMIC_DISCREPANCY -> new ExpectedOutcome(r.messageId(), r.tradeId(), r.scenario(),
                    "EXCEPTION", "COUNTERPARTY_MATCHING_DISPUTE",
                    "strike=99.99; M3 rule: plausibility range for FX_OPTION");
            case SIMULATE_TIMEOUT -> new ExpectedOutcome(r.messageId(), r.tradeId(), r.scenario(),
                    "DEMO_ONLY", null,
                    "retry-then-success if M3 handles simulateTimeout; ignored by integration test");
            case DUPLICATE -> new ExpectedOutcome(r.messageId(), r.tradeId(), r.scenario(),
                    "STP_THEN_DUPLICATE_IGNORED", null,
                    "1 confirmation + 1 DUPLICATE_IGNORED audit for this messageId");
            case MALFORMED -> new ExpectedOutcome(r.messageId(), r.tradeId(), r.scenario(),
                    "DLQ", null, "unparseable JSON; key = messageId");
            case OUT_OF_ORDER_AMEND -> new ExpectedOutcome(r.messageId(), r.tradeId(), r.scenario(),
                    "EXCEPTION", "TECHNICAL_PROCESSING_FAILURE",
                    "AMEND without prior NEW; M3 should reject");
        };
    }
}
