package com.capstone.events;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ContractConstantsTest {
    @Test
    void topicNamesMatchPhaseZero() {
        assertThat(new String[]{Topics.TRADE_RAW, Topics.TRADE_ACCEPTED, Topics.TRADE_ENRICHED,
                Topics.STP_VALIDATED, Topics.CONFIRMATION_GENERATED, Topics.EXCEPTION_CREATED,
                Topics.EXCEPTION_CLASSIFIED, Topics.WORKITEM_LINKED, Topics.MANUAL_REVIEW_REQUIRED,
                Topics.DEADLETTER_TRADE}).containsExactly("trade.raw", "trade.accepted", "trade.enriched",
                "stp.validated", "confirmation.generated", "exception.created", "exception.classified",
                "workitem.linked", "manual.review.required", "deadletter.trade");
    }

    @Test
    void stageAndHeaderNamesMatchPhaseZero() {
        assertThat(new String[]{Stages.INGESTION, Stages.ENRICHMENT, Stages.STP_VALIDATION,
                Stages.CONFIRMATION, Stages.EXCEPTION_CREATION, Stages.CLASSIFICATION,
                Stages.WORKITEM_LINKING}).containsExactly("INGESTION", "ENRICHMENT", "STP_VALIDATION",
                "CONFIRMATION", "EXCEPTION_CREATION", "CLASSIFICATION", "WORKITEM_LINKING");
        assertThat(new String[]{EventHeaders.MESSAGE_ID, EventHeaders.CORRELATION_ID,
                EventHeaders.EVENT_TYPE, EventHeaders.SCHEMA_VERSION, EventHeaders.STAGE,
                EventHeaders.CREATED_TS, EventHeaders.SIMULATE_TIMEOUT})
                .containsExactly("messageId", "correlationId", "eventType", "schemaVersion",
                        "stage", "createdTimestamp", "simulateTimeout");
    }
}
