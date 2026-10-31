package com.capstone.events;

/** Stage identifiers used by IdempotencyService and the DLQ failedStage header. §6 of the contract. */
public final class Stages {
    public static final String INGESTION          = "INGESTION";
    public static final String ENRICHMENT         = "ENRICHMENT";
    public static final String STP_VALIDATION     = "STP_VALIDATION";
    public static final String CONFIRMATION       = "CONFIRMATION";
    public static final String EXCEPTION_CREATION = "EXCEPTION_CREATION";
    public static final String CLASSIFICATION     = "CLASSIFICATION";
    public static final String WORKITEM_LINKING   = "WORKITEM_LINKING";

    private Stages() {}
}
