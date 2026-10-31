package com.capstone.events;

/** Topic names. Frozen in docs/event-contract.md v1.0 §2. Never hardcode these anywhere else. */
public final class Topics {
    public static final String TRADE_RAW               = "trade.raw";
    public static final String TRADE_ACCEPTED          = "trade.accepted";
    public static final String TRADE_ENRICHED          = "trade.enriched";
    public static final String STP_VALIDATED           = "stp.validated";
    public static final String CONFIRMATION_GENERATED  = "confirmation.generated";
    public static final String EXCEPTION_CREATED       = "exception.created";
    public static final String EXCEPTION_CLASSIFIED    = "exception.classified";
    public static final String WORKITEM_LINKED         = "workitem.linked";
    public static final String MANUAL_REVIEW_REQUIRED  = "manual.review.required";
    public static final String DEADLETTER_TRADE        = "deadletter.trade";

    private Topics() {}
}
