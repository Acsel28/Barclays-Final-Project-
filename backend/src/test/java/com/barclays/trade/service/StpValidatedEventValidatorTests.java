package com.barclays.trade.service;

import com.capstone.events.EventHeaders;
import com.capstone.events.EventType;
import com.capstone.events.Stages;
import com.capstone.events.model.MessageHeader;
import com.capstone.events.model.TradeMessage;
import com.capstone.events.model.TradeStpValidatedMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

class StpValidatedEventValidatorTests {
    @Test void acceptsPhase0EnvelopeOnlyWhenAllFrozenHeadersAndTradeKeyMatch() throws Exception {
        ObjectMapper mapper = mock(ObjectMapper.class);
        var event = event();
        when(mapper.readValue("raw-json", TradeStpValidatedMessage.class)).thenReturn(event);
        var record = new ConsumerRecord<String, String>("stp.validated", 0, 0L, "TRD-1", "raw-json");
        addHeaders(record);

        assertThat(new StpValidatedEventValidator(mapper).parseAndValidate(record, Stages.CONFIRMATION))
                .isEqualTo(event);
    }

    @Test void rejectsMismatchedKafkaKeyAsPermanentStageFailure() throws Exception {
        ObjectMapper mapper = mock(ObjectMapper.class);
        when(mapper.readValue("raw-json", TradeStpValidatedMessage.class)).thenReturn(event());
        var record = new ConsumerRecord<String, String>("stp.validated", 0, 0L, "OTHER", "raw-json");
        addHeaders(record);

        assertThatThrownBy(() -> new StpValidatedEventValidator(mapper)
                .parseAndValidate(record, Stages.EXCEPTION_CREATION))
                .isInstanceOf(PermanentIngestionException.class)
                .extracting(failure -> ((PermanentIngestionException) failure).failedStage())
                .isEqualTo(Stages.EXCEPTION_CREATION);
    }

    private static void addHeaders(ConsumerRecord<String, String> record) {
        header(record, EventHeaders.MESSAGE_ID, "MSG-1");
        header(record, EventHeaders.CORRELATION_ID, "CORR-1");
        header(record, EventHeaders.EVENT_TYPE, "NEW_TRADE");
        header(record, EventHeaders.SCHEMA_VERSION, "capstone-fpml-json-1.0");
        header(record, EventHeaders.STAGE, Stages.STP_VALIDATION);
        header(record, EventHeaders.CREATED_TS, "2026-11-14T10:00:00Z");
    }
    private static void header(ConsumerRecord<String, String> record, String name, String value) {
        record.headers().add(new RecordHeader(name, value.getBytes(StandardCharsets.UTF_8)));
    }
    private static TradeStpValidatedMessage event() {
        return new TradeStpValidatedMessage(new MessageHeader("MSG-1", "CORR-1", EventType.NEW_TRADE,
                "capstone-fpml-json-1.0", Instant.parse("2026-11-14T10:00:00Z")),
                new TradeMessage.Trade("TRD-1", 1, "SRC", "FX_OPTION", null, null, null, List.of(),
                        new TradeMessage.Economics(null, "USD", null, null, null, null, null, null), null),
                new TradeStpValidatedMessage.StpResult(TradeStpValidatedMessage.Status.PASS, List.of()));
    }
}
