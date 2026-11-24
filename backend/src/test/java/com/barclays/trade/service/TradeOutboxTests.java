package com.barclays.trade.service;

import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.TradeRepository;
import com.capstone.events.EventHeaders;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.web.client.HttpClientErrorException;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class TradeOutboxTests {
    @Mock private TradeRepository trades;
    @Mock private KafkaTemplate<String, String> kafka;
    @Mock private TradeOutboxService outbox;

    @Test void publisherSendsFrozenTopicKeyPayloadAndHeadersThenMarksPublished() {
        Trade trade = trade();
        when(trades.findOutboxChanges("0", 10)).thenReturn(new TradeRepository.Changes(List.of(trade), "sequence-1", true));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        TradeAcceptedOutboxPublisher publisher = new TradeAcceptedOutboxPublisher(trades, outbox, kafka, 10,
                java.time.Duration.ofSeconds(1));

        publisher.poll();

        ArgumentCaptor<ProducerRecord<String, String>> sent = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(sent.capture());
        assertThat(sent.getValue().topic()).isEqualTo(Topics.TRADE_ACCEPTED);
        assertThat(sent.getValue().key()).isEqualTo("trade-1");
        assertThat(sent.getValue().value()).isEqualTo("{\"messageHeader\":{},\"trade\":{}}");
        assertThat(new String(sent.getValue().headers().lastHeader(EventHeaders.STAGE).value()))
                .isEqualTo(Stages.INGESTION);
        verify(outbox).markPublished("trade-1", "event-1");
        verify(outbox, never()).recordFailure(anyString(), anyString(), anyString());
    }

    @Test void sharedPublisherAlsoPublishesEnrichmentIntentToTradeEnriched() {
        Trade trade = tradeWithRevision(null);
        Trade.OutboxIntent intent = trade.getOutbox().getFirst();
        intent.setTopic(Topics.TRADE_ENRICHED);
        intent.setEventId("message-1::ENRICHMENT::trade.enriched");
        intent.setPayload("{\"messageHeader\":{},\"trade\":{},\"enrichment\":{}}");
        intent.setHeaders(Map.of(EventHeaders.STAGE, Stages.ENRICHMENT,
                EventHeaders.MESSAGE_ID, "message-1"));
        when(trades.findOutboxChanges("0", 10)).thenReturn(new TradeRepository.Changes(List.of(trade), "sequence-1", true));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));

        new TradeAcceptedOutboxPublisher(trades, outbox, kafka, 10, java.time.Duration.ofSeconds(1)).poll();

        ArgumentCaptor<ProducerRecord<String, String>> sent = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(sent.capture());
        assertThat(sent.getValue().topic()).isEqualTo(Topics.TRADE_ENRICHED);
        assertThat(sent.getValue().key()).isEqualTo("trade-1");
        assertThat(new String(sent.getValue().headers().lastHeader(EventHeaders.STAGE).value()))
                .isEqualTo(Stages.ENRICHMENT);
        verify(outbox).markPublished("trade-1", "message-1::ENRICHMENT::trade.enriched");
    }

    @Test void sharedPublisherPublishesStpValidatedWithTradeKeyAndStageHeaders() {
        Trade trade = tradeWithRevision(null);
        Trade.OutboxIntent intent = trade.getOutbox().getFirst();
        intent.setTopic(Topics.STP_VALIDATED);
        intent.setEventId("message-1::STP_VALIDATION::stp.validated");
        intent.setPayload("{\"stpResult\":{\"status\":\"PASS\",\"reasons\":[]}}");
        intent.setHeaders(Map.of(EventHeaders.STAGE, Stages.STP_VALIDATION,
                EventHeaders.MESSAGE_ID, "message-1"));
        when(trades.findOutboxChanges("0", 10)).thenReturn(new TradeRepository.Changes(List.of(trade), "sequence-1", true));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));

        new TradeAcceptedOutboxPublisher(trades, outbox, kafka, 10, java.time.Duration.ofSeconds(1)).poll();

        ArgumentCaptor<ProducerRecord<String, String>> sent = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(sent.capture());
        assertThat(sent.getValue().topic()).isEqualTo(Topics.STP_VALIDATED);
        assertThat(sent.getValue().key()).isEqualTo("trade-1");
        assertThat(sent.getValue().value()).contains("\"status\":\"PASS\"");
        assertThat(new String(sent.getValue().headers().lastHeader(EventHeaders.STAGE).value()))
                .isEqualTo(Stages.STP_VALIDATION);
        verify(outbox).markPublished("trade-1", "message-1::STP_VALIDATION::stp.validated");
    }

    @Test void failedSendLeavesIntentPendingAndRecordsDiagnostic() {
        Trade trade = trade();
        when(trades.findOutboxChanges("0", 10)).thenReturn(new TradeRepository.Changes(List.of(trade), "sequence-1", true));
        CompletableFuture<SendResult<String, String>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new IllegalStateException("broker unavailable"));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(failed);
        TradeAcceptedOutboxPublisher publisher = new TradeAcceptedOutboxPublisher(trades, outbox, kafka, 10,
                java.time.Duration.ofMillis(10));

        publisher.poll();

        verify(outbox, never()).markPublished(anyString(), anyString());
        verify(outbox).recordFailure(eq("trade-1"), eq("event-1"), contains("broker unavailable"));
    }

    @Test void restartRescansPendingIntentAndRetryUsesSameDeterministicIdentity() {
        Trade trade = trade();
        when(trades.findOutboxChanges("0", 10)).thenReturn(new TradeRepository.Changes(List.of(trade), "sequence-1", true));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        new TradeAcceptedOutboxPublisher(trades, outbox, kafka, 10, java.time.Duration.ofSeconds(1)).poll();
        new TradeAcceptedOutboxPublisher(trades, outbox, kafka, 10, java.time.Duration.ofSeconds(1)).poll();

        ArgumentCaptor<ProducerRecord<String, String>> records = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka, times(2)).send(records.capture());
        assertThat(records.getAllValues()).allSatisfy(record -> assertThat(record.key()).isEqualTo("trade-1"));
        assertThat(records.getAllValues().get(0).headers().lastHeader(EventHeaders.MESSAGE_ID).value())
                .isEqualTo(records.getAllValues().get(1).headers().lastHeader(EventHeaders.MESSAGE_ID).value());
        verify(outbox, times(2)).markPublished("trade-1", "event-1");
    }

    @Test void outboxStatusUpdateReReadsLatestRevisionAfter409() {
        Trade first = tradeWithRevision("1-first");
        Trade latest = tradeWithRevision("2-latest");
        when(trades.findById("trade-1")).thenReturn(first, latest);
        when(trades.save(any(Trade.class))).thenThrow(new HttpClientErrorException(org.springframework.http.HttpStatus.CONFLICT))
                .thenAnswer(invocation -> invocation.getArgument(0));

        new TradeOutboxService(trades).markPublished("trade-1", "event-1");

        ArgumentCaptor<Trade> saves = ArgumentCaptor.forClass(Trade.class);
        verify(trades, times(2)).save(saves.capture());
        assertThat(saves.getAllValues().get(0).getRev()).isEqualTo("1-first");
        assertThat(saves.getAllValues().get(1).getRev()).isEqualTo("2-latest");
        assertThat(saves.getAllValues().get(1).getOutbox().getFirst().getStatus())
                .isEqualTo(Trade.OutboxIntent.Status.PUBLISHED);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {Topics.CONFIRMATION_GENERATED, Topics.EXCEPTION_CREATED,
            Topics.EXCEPTION_CLASSIFIED, Topics.WORKITEM_LINKED, Topics.MANUAL_REVIEW_REQUIRED})
    void publishesExceptionPipelineIntentsThroughExistingAcknowledgedPublisher(String topic) {
        Trade trade = trade();
        trade.getOutbox().getFirst().setTopic(topic);
        when(trades.findOutboxChanges("0", 10)).thenReturn(new TradeRepository.Changes(List.of(trade), "sequence-1", true));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        new TradeAcceptedOutboxPublisher(trades, outbox, kafka, 10, java.time.Duration.ofSeconds(1)).poll();
        ArgumentCaptor<ProducerRecord<String, String>> sent = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(sent.capture());
        assertThat(sent.getValue().topic()).isEqualTo(topic);
        assertThat(sent.getValue().key()).isEqualTo("trade-1");
        verify(outbox).markPublished("trade-1", "event-1");
    }

    @Test void checkpointAdvancesAcrossPagesAndDiscoversLaterChangesWithoutRescanningHistory() {
        when(trades.findOutboxChanges("0", 10)).thenReturn(new TradeRepository.Changes(List.of(), "seq-10", false));
        when(trades.findOutboxChanges("seq-10", 10)).thenReturn(new TradeRepository.Changes(List.of(), "seq-20", true));
        when(trades.findOutboxChanges("seq-20", 10)).thenReturn(new TradeRepository.Changes(List.of(trade()), "seq-21", true));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        var publisher = new TradeAcceptedOutboxPublisher(trades, outbox, kafka, 10, java.time.Duration.ofSeconds(1));
        publisher.poll(); publisher.poll();
        verify(trades, times(1)).findOutboxChanges("0", 10);
        verify(outbox).markPublished("trade-1", "event-1");
    }

    @Test void sendAndFailureWriteErrorsRetainCheckpointAndPreserveIntentOrder() {
        Trade trade = trade();
        Trade.OutboxIntent second = trade().getOutbox().getFirst(); second.setEventId("event-2");
        trade.setOutbox(List.of(trade.getOutbox().getFirst(), second));
        when(trades.findOutboxChanges("0", 10)).thenReturn(new TradeRepository.Changes(List.of(trade), "seq-1", true));
        when(kafka.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("unavailable")))
                .thenReturn(CompletableFuture.completedFuture(null));
        doThrow(new IllegalStateException("DB unavailable")).when(outbox).recordFailure(anyString(), anyString(), anyString());
        var publisher = new TradeAcceptedOutboxPublisher(trades, outbox, kafka, 10, java.time.Duration.ofSeconds(1));
        publisher.poll();
        verify(kafka, times(1)).send(any(ProducerRecord.class));
        verify(outbox, never()).markPublished(anyString(), anyString());
        publisher.poll();
        verify(trades, times(2)).findOutboxChanges("0", 10);
        var ordered = inOrder(outbox);
        ordered.verify(outbox).markPublished("trade-1", "event-1");
        ordered.verify(outbox).markPublished("trade-1", "event-2");
    }

    @Test void failedPublicationFlagWriteDoesNotAcknowledgeChangesPage() {
        when(trades.findOutboxChanges("0", 10)).thenReturn(new TradeRepository.Changes(List.of(trade()), "seq-1", true));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        doThrow(new IllegalStateException("DB unavailable")).doNothing().when(outbox).markPublished("trade-1", "event-1");
        var publisher = new TradeAcceptedOutboxPublisher(trades, outbox, kafka, 10, java.time.Duration.ofSeconds(1));
        publisher.poll(); publisher.poll();
        verify(trades, times(2)).findOutboxChanges("0", 10);
        verify(kafka, times(2)).send(any(ProducerRecord.class));
    }

    @Test void parallelPublisherOverlapsDifferentTradesButWaitsForAllDurableWrites() {
        Trade first = trade(); Trade second = trade(); second.setTradeId("trade-2");
        second.getOutbox().getFirst().setKey("trade-2");
        when(trades.findOutboxChanges("0", 10)).thenReturn(new TradeRepository.Changes(List.of(first, second), "seq-1", true));
        var entered = new java.util.concurrent.CountDownLatch(2);
        when(kafka.send(any(ProducerRecord.class))).thenAnswer(invocation -> {
            entered.countDown();
            assertThat(entered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            return CompletableFuture.completedFuture(null);
        });
        var publisher = new TradeAcceptedOutboxPublisher(trades, outbox, kafka, 10, java.time.Duration.ofSeconds(1));
        when(outbox.markPublishedBatch(anyMap())).thenReturn(new TradeOutboxService.PublicationBatch(List.of(), true));
        publisher.configureWorkers(2);
        try {
            publisher.poll();
            verify(outbox).markPublishedBatch(argThat(batch -> batch.size() == 2
                    && batch.get("trade-1").size() == 1 && batch.get("trade-2").size() == 1));
        } finally { publisher.stopWorkers(); }
    }

    @Test void bulkPublicationRetriesOnlyConflictingRowsAgainstLatestRevision() {
        Trade first = trade(); Trade second = secondTrade();
        when(trades.findByIds(anyList())).thenReturn(List.of(first, second));
        when(trades.saveBatch(anyList())).thenReturn(List.of(
                new com.barclays.trade.repository.CouchDbRepository.BulkResult("trade-1", null),
                new com.barclays.trade.repository.CouchDbRepository.BulkResult("trade-2", "conflict")));
        when(trades.findById("trade-2")).thenReturn(secondTrade());
        when(trades.save(any())).thenAnswer(call -> call.getArgument(0));
        var result = new TradeOutboxService(trades).markPublishedBatch(Map.of(
                "trade-1", List.of(trade().getOutbox().getFirst()), "trade-2", List.of(secondTrade().getOutbox().getFirst())));
        assertThat(result.complete()).isTrue(); assertThat(result.published()).hasSize(2);
        verify(trades).findById("trade-2"); verify(trades, never()).findById("trade-1");
        verify(trades).saveBatch(argThat(documents -> documents.size() == 2 && documents.stream()
                .allMatch(t -> t.getOutbox().getFirst().getStatus() == Trade.OutboxIntent.Status.PUBLISHED)));
    }

    @Test void partialBulkFailureRetainsCheckpointAndDoesNotReportFailedRowsAsPublished() {
        when(trades.findByIds(anyList())).thenReturn(List.of(trade(), secondTrade()));
        when(trades.saveBatch(anyList())).thenReturn(List.of(
                new com.barclays.trade.repository.CouchDbRepository.BulkResult("trade-1", null),
                new com.barclays.trade.repository.CouchDbRepository.BulkResult("trade-2", "forbidden")));
        when(trades.findById("trade-2")).thenReturn(secondTrade());
        var result = new TradeOutboxService(trades).markPublishedBatch(Map.of(
                "trade-1", List.of(trade().getOutbox().getFirst()), "trade-2", List.of(secondTrade().getOutbox().getFirst())));
        assertThat(result.complete()).isFalse();
        assertThat(result.published()).extracting(TradeOutboxService.Publication::tradeId).containsExactly("trade-1");
        assertThat(result.published().getFirst().confirmedAt()).isNotNull();
        verify(trades).save(argThat(t -> t.getOutbox().getFirst().getStatus() == Trade.OutboxIntent.Status.PENDING
                && t.getOutbox().getFirst().getLastDiagnostic().contains("forbidden")));
    }

    @Test void alreadyPublishedRowsAreNotWrittenOrCountedAgain() {
        Trade stored = trade(); stored.getOutbox().getFirst().setStatus(Trade.OutboxIntent.Status.PUBLISHED);
        when(trades.findByIds(anyList())).thenReturn(List.of(stored));
        var result = new TradeOutboxService(trades).markPublishedBatch(Map.of("trade-1", List.of(trade().getOutbox().getFirst())));
        assertThat(result.complete()).isTrue(); assertThat(result.published()).isEmpty();
        verify(trades, never()).saveBatch(anyList()); verify(trades, never()).save(any());
    }

    @Test void parallelPartialPublicationFailureDoesNotAdvanceChangesCheckpoint() {
        when(trades.findOutboxChanges("0", 10)).thenReturn(new TradeRepository.Changes(List.of(trade()), "seq-1", true));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        when(outbox.markPublishedBatch(anyMap())).thenReturn(new TradeOutboxService.PublicationBatch(List.of(), false));
        var publisher = new TradeAcceptedOutboxPublisher(trades, outbox, kafka, 10, java.time.Duration.ofSeconds(1));
        publisher.configureWorkers(2);
        try { publisher.poll(); publisher.poll(); verify(trades, times(2)).findOutboxChanges("0", 10); }
        finally { publisher.stopWorkers(); }
    }

    @Test void bulkHttpAcknowledgementsRetainRevisionsAndExposePerDocumentConflicts() {
        var builder = org.springframework.web.client.RestClient.builder().baseUrl("http://couch.test");
        var server = org.springframework.test.web.client.MockRestServiceServer.bindTo(builder).build();
        server.expect(org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo("http://couch.test/trades/_bulk_docs"))
                .andExpect(org.springframework.test.web.client.match.MockRestRequestMatchers.method(org.springframework.http.HttpMethod.POST))
                .andExpect(org.springframework.test.web.client.match.MockRestRequestMatchers.content().json(
                        "{\"docs\":[{\"_id\":\"trade-1\",\"_rev\":\"1-first\"},{\"_id\":\"trade-2\",\"_rev\":\"2-second\"}]}"))
                .andRespond(org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess(
                        "[{\"id\":\"trade-1\",\"ok\":true,\"rev\":\"2-new\"},{\"id\":\"trade-2\",\"error\":\"conflict\"}]",
                        org.springframework.http.MediaType.APPLICATION_JSON));
        Trade first = tradeWithRevision("1-first"), second = secondTrade(); second.setRev("2-second");
        var result = new com.barclays.trade.repository.CouchDbRepository(builder.build()).saveBatch("trades", List.of(first, second));
        assertThat(result.getFirst().error()).isNull(); assertThat(result.getLast().error()).isEqualTo("conflict");
        server.verify();
    }

    @Test void incompleteBulkAcknowledgementFailsClosed() {
        var builder = org.springframework.web.client.RestClient.builder().baseUrl("http://couch.test");
        var server = org.springframework.test.web.client.MockRestServiceServer.bindTo(builder).build();
        server.expect(org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo("http://couch.test/trades/_bulk_docs"))
                .andRespond(org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess("[]", org.springframework.http.MediaType.APPLICATION_JSON));
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                new com.barclays.trade.repository.CouchDbRepository(builder.build()).saveBatch("trades", List.of(trade())))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Incomplete");
        server.verify();
    }

    @Test void batchedPublisherRetainsPerTradeEventOrderBeforeDurableMarking() {
        Trade trade = trade(); var second = trade().getOutbox().getFirst();
        second.setEventId("event-2"); second.setTopic(Topics.TRADE_ENRICHED);
        trade.setOutbox(List.of(trade.getOutbox().getFirst(), second));
        when(trades.findOutboxChanges("0", 10)).thenReturn(new TradeRepository.Changes(List.of(trade), "seq-1", true));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        when(outbox.markPublishedBatch(anyMap())).thenReturn(new TradeOutboxService.PublicationBatch(List.of(), true));
        var publisher = new TradeAcceptedOutboxPublisher(trades, outbox, kafka, 10, java.time.Duration.ofSeconds(1));
        publisher.configureWorkers(2);
        try {
            publisher.poll();
            var ordered = inOrder(kafka, outbox);
            ordered.verify(kafka).send(argThat((ProducerRecord<String,String> record) -> Topics.TRADE_ACCEPTED.equals(record.topic())));
            ordered.verify(kafka).send(argThat((ProducerRecord<String,String> record) -> Topics.TRADE_ENRICHED.equals(record.topic())));
            ordered.verify(outbox).markPublishedBatch(argThat(batch -> batch.get("trade-1").stream()
                    .map(Trade.OutboxIntent::getEventId).toList().equals(List.of("event-1", "event-2"))));
        } finally { publisher.stopWorkers(); }
    }

    private static Trade secondTrade() {
        Trade second = trade(); second.setId("trade-2"); second.setTradeId("trade-2");
        second.getOutbox().getFirst().setKey("trade-2"); return second;
    }

    private static Trade trade() {
        Trade trade = tradeWithRevision(null);
        Trade.OutboxIntent intent = trade.getOutbox().getFirst();
        intent.setPayload("{\"messageHeader\":{},\"trade\":{}}");
        intent.setHeaders(Map.of(EventHeaders.STAGE, Stages.INGESTION,
                EventHeaders.MESSAGE_ID, "message-1"));
        return trade;
    }

    private static Trade tradeWithRevision(String revision) {
        Trade trade = new Trade();
        trade.setId("trade-1");
        trade.setRev(revision);
        trade.setTradeId("trade-1");
        Trade.OutboxIntent intent = new Trade.OutboxIntent();
        intent.setEventId("event-1");
        intent.setTopic(Topics.TRADE_ACCEPTED);
        intent.setKey("trade-1");
        intent.setStatus(Trade.OutboxIntent.Status.PENDING);
        trade.setOutbox(List.of(intent));
        return trade;
    }
}
