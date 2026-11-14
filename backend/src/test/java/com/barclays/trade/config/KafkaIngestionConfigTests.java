package com.barclays.trade.config;

import com.barclays.trade.service.PermanentIngestionException;
import com.capstone.events.EventHeaders;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class KafkaIngestionConfigTests {
    @Test void permanentFailurePublishesOriginalValueAndContractDlqHeaders() {
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        RecordHeaders original = new RecordHeaders();
        original.add(EventHeaders.MESSAGE_ID, "m-1".getBytes(StandardCharsets.UTF_8));
        original.add("custom", "kept".getBytes(StandardCharsets.UTF_8));
        ConsumerRecord<String, String> source = new ConsumerRecord<>("trade.raw", 2, 10,
                null, "{malformed");
        original.forEach(header -> source.headers().add(header));

        KafkaIngestionConfig.deadLetterRecoverer(kafka).accept(source,
                new PermanentIngestionException("bad body"));

        var record = sent(kafka);
        assertThat(record.topic()).isEqualTo(Topics.DEADLETTER_TRADE);
        assertThat(record.key()).isEqualTo("m-1");
        assertThat(record.value()).isEqualTo("{malformed");
        assertThat(text(record, "custom")).isEqualTo("kept");
        assertThat(text(record, EventHeaders.ERROR_TYPE)).isEqualTo("PERMANENT");
        assertThat(text(record, EventHeaders.RETRY_COUNT)).isEqualTo("0");
        assertThat(text(record, EventHeaders.ORIGINAL_TOPIC)).isEqualTo("trade.raw");
        assertThat(text(record, EventHeaders.ORIGINAL_PARTITION)).isEqualTo("2");
        assertThat(text(record, EventHeaders.ORIGINAL_OFFSET)).isEqualTo("10");
        assertThat(text(record, EventHeaders.FAILED_STAGE)).isEqualTo("INGESTION");
        assertThat(text(record, EventHeaders.ERROR_MESSAGE)).isEqualTo("bad body");
        assertThat(text(record, "kafka_dlt-original-consumer-group")).isEqualTo("ingestion-group");
        assertThat(text(record, "kafka_dlt-exception-fqcn")).isEqualTo(PermanentIngestionException.class.getName());
    }

    @Test void transientFailureIsMarkedAfterThreeRetries() {
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        ConsumerRecord<String, String> source = new ConsumerRecord<>("trade.raw", 0, 1,
                "trade-1", "payload");

        KafkaIngestionConfig.deadLetterRecoverer(kafka).accept(source, new IllegalStateException("offline"));

        var record = sent(kafka);
        assertThat(text(record, EventHeaders.ERROR_TYPE)).isEqualTo("TRANSIENT");
        assertThat(text(record, EventHeaders.RETRY_COUNT)).isEqualTo("3");
        assertThat(record.value()).isEqualTo("payload");
    }

    @Test void firstFailureTimestampSurvivesRetriesAndIsPublishedToDlq() {
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        Instant firstFailure = Instant.parse("2026-11-14T10:15:30Z");
        AtomicReference<Instant> now = new AtomicReference<>(firstFailure);
        var tracker = new KafkaIngestionConfig.FirstFailureTimestampTracker(now::get);
        ConsumerRecord<String, String> source = new ConsumerRecord<>("trade.raw", 0, 4,
                "trade-4", "original-payload");

        tracker.failedDelivery(source, new IllegalStateException("first attempt"), 1);
        assertThat(tracker.timestampFor(source)).isEqualTo(firstFailure.toString());

        now.set(firstFailure.plusSeconds(3));
        tracker.failedDelivery(source, new IllegalStateException("second attempt"), 2);
        now.set(firstFailure.plusSeconds(7));
        tracker.failedDelivery(source, new IllegalStateException("third attempt"), 3);

        KafkaIngestionConfig.deadLetterRecoverer(kafka, tracker)
                .accept(source, new IllegalStateException("retries exhausted"));

        var dlq = sent(kafka);
        assertThat(text(dlq, EventHeaders.FIRST_FAILURE_TS)).isEqualTo(firstFailure.toString());
        assertThat(dlq.value()).isEqualTo("original-payload");
        verify(kafka).send(any(ProducerRecord.class));
        tracker.recovered(source, new IllegalStateException("recovered"));
        assertThat(tracker.timestampFor(source)).isEqualTo(firstFailure.plusSeconds(7).toString());
    }

    @Test void existingFirstFailureTimestampIsNotOverwritten() {
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        Instant originalFailure = Instant.parse("2026-11-14T09:00:00Z");
        ConsumerRecord<String, String> source = new ConsumerRecord<>("trade.raw", 0, 5,
                "trade-5", "payload");
        source.headers().add(EventHeaders.FIRST_FAILURE_TS,
                originalFailure.toString().getBytes(StandardCharsets.UTF_8));
        var tracker = new KafkaIngestionConfig.FirstFailureTimestampTracker(
                () -> originalFailure.plusSeconds(120));

        tracker.failedDelivery(source, new IllegalStateException("retry"), 2);
        KafkaIngestionConfig.deadLetterRecoverer(kafka, tracker)
                .accept(source, new IllegalStateException("retries exhausted"));

        assertThat(text(sent(kafka), EventHeaders.FIRST_FAILURE_TS)).isEqualTo(originalFailure.toString());
    }

    @Test void failedDlqSendThrowsSoErrorHandlerCannotRecoverAndCommitRecord() {
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        CompletableFuture<?> failedSend = new CompletableFuture<>();
        failedSend.completeExceptionally(new IllegalStateException("broker unavailable"));
        when(kafka.send(any(ProducerRecord.class))).thenReturn((CompletableFuture) failedSend);
        ConsumerRecord<String, String> source = new ConsumerRecord<>("trade.raw", 0, 6,
                "trade-6", "payload");

        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                KafkaIngestionConfig.deadLetterRecoverer(kafka).accept(source,
                        new IllegalStateException("processing failed")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Could not durably publish");
    }

    @Test void enrichmentFailuresCarryEnrichmentStageIntoDlqDiagnostics() {
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        ConsumerRecord<String, String> source = new ConsumerRecord<>("trade.accepted", 0, 7,
                "trade-7", "payload");

        KafkaIngestionConfig.deadLetterRecoverer(kafka).accept(source,
                new PermanentIngestionException("bad enrichment event", Stages.ENRICHMENT));

        var dlq = sent(kafka);
        assertThat(text(dlq, EventHeaders.FAILED_STAGE)).isEqualTo(Stages.ENRICHMENT);
        assertThat(text(dlq, "kafka_dlt-original-consumer-group")).isEqualTo("enrichment-group");
    }

    @Test void stpFailuresCarryStpStageAndConsumerGroupIntoDlqDiagnostics() {
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        ConsumerRecord<String, String> source = new ConsumerRecord<>("trade.enriched", 0, 8,
                "trade-8", "payload");

        KafkaIngestionConfig.deadLetterRecoverer(kafka).accept(source,
                new PermanentIngestionException("bad STP event", Stages.STP_VALIDATION));

        var dlq = sent(kafka);
        assertThat(text(dlq, EventHeaders.FAILED_STAGE)).isEqualTo(Stages.STP_VALIDATION);
        assertThat(text(dlq, "kafka_dlt-original-consumer-group")).isEqualTo("stp-group");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"CLASSIFICATION,classification-group", "WORKITEM_LINKING,workitem-group"})
    void exceptionPipelineFailuresCarryCorrectStageConsumerGroup(String stage, String group) {
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        ConsumerRecord<String, String> source = new ConsumerRecord<>("exception.created", 0, 9,
                "trade-9", "payload");

        KafkaIngestionConfig.deadLetterRecoverer(kafka).accept(source,
                new PermanentIngestionException("bad exception event", stage));

        var dlq = sent(kafka);
        assertThat(text(dlq, EventHeaders.FAILED_STAGE)).isEqualTo(stage);
        assertThat(text(dlq, "kafka_dlt-original-consumer-group")).isEqualTo(group);
    }

    @SuppressWarnings("unchecked")
    private static ProducerRecord<String, String> sent(KafkaTemplate<String, String> kafka) {
        var captor = org.mockito.ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(captor.capture());
        return (ProducerRecord<String, String>) captor.getValue();
    }

    private static String text(ProducerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}
