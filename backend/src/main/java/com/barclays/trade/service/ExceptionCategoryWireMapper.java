package com.barclays.trade.service;

import com.barclays.trade.enums.ExceptionCategory;

/** Deterministic mapping from backend taxonomy to the category vocabulary in phase-0 §4.4. */
public final class ExceptionCategoryWireMapper {
    private ExceptionCategoryWireMapper() {}

    public record Mapping(String wireCategory, String diagnosticCategory) {}

    public static Mapping map(ExceptionCategory internal) {
        if (internal == null) throw new IllegalArgumentException("Internal exception category is required.");
        return switch (internal) {
            case MISSING_ECONOMIC_DATA -> exact("MISSING_ECONOMIC_DATA");
            case MISSING_STATIC_REFERENCE_DATA -> exact("MISSING_REFERENCE_DATA");
            case TEMPLATE_ISSUE -> exact("TEMPLATE_ISSUE");
            case BUSINESS_RULE_FAILURE -> exact("BUSINESS_RULE_FAILURE");
            case TECHNICAL_PROCESSING_FAILURE -> exact("TECHNICAL_PROCESSING_FAILURE");
            case COUNTERPARTY_MATCHING_DISPUTE -> exact("COUNTERPARTY_MATCHING_DISPUTE");
            // Phase-0 has no more specific wire value. Keep the backend distinction in `details`.
            case INVALID_TRADE_DATA, PROCESSING_DELAY, CURRENCY_AMOUNT_DISCREPANCY,
                    DOCUMENTATION_ISSUE, COMPLIANCE_REVIEW, WORKFLOW_INCONSISTENCY ->
                    new Mapping("BUSINESS_RULE_FAILURE", internal.name());
        };
    }

    private static Mapping exact(String value) { return new Mapping(value, null); }
}
