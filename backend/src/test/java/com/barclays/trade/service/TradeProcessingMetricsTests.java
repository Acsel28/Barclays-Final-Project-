package com.barclays.trade.service;

import com.barclays.trade.model.IdempotencyRecord;
import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.IdempotencyRepository;
import com.barclays.trade.repository.TradeRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class TradeProcessingMetricsTests {
    @Test void timestampsIncludeFullElapsedTimeAndLabelsAreBounded() {
        var receipts = mock(IdempotencyRepository.class);
        var registry = new SimpleMeterRegistry();
        var metrics = new TradeProcessingMetrics(receipts, mock(TradeRepository.class), registry);
        var receipt = new IdempotencyRecord();
        receipt.setCreatedAt(Instant.parse("2026-11-17T00:00:00Z"));
        when(receipts.findById("idem::INGESTION::M1")).thenReturn(receipt);
        var trade = new Trade(); trade.setMessageId("M1"); trade.setTradeId("T1");
        metrics.confirmationSaved(trade, Instant.parse("2026-11-17T00:00:12Z"));
        var timer = registry.get("trade.processing.e2e").tag("outcome", "CONFIRMATION").timer();
        assertThat(timer.count()).isEqualTo(1);
        assertThat(timer.totalTime(TimeUnit.SECONDS)).isEqualTo(12);
        assertThat(timer.getId().getTags()).hasSize(1);
        metrics.confirmationSaved(trade, Instant.parse("2026-11-16T23:59:59Z"));
        assertThat(timer.count()).isEqualTo(1); // Clock skew does not manufacture a sample.
        var raw = new ConsumerRecord<String,String>("trade.raw", 0, 1, "T1", "{}");
        assertThat(metrics.firstConsumed(raw)).isEqualTo(metrics.firstConsumed(raw));
    }

    @Test void metricsFailureNeverFailsSuccessfulBusinessPersistence() {
        var receipts = mock(IdempotencyRepository.class);
        when(receipts.findById(anyString())).thenThrow(new IllegalStateException("DB unavailable"));
        var metrics = new TradeProcessingMetrics(receipts, mock(TradeRepository.class), new SimpleMeterRegistry());
        var trade = new Trade(); trade.setMessageId("M1"); trade.setTradeId("T1");
        assertThatCode(() -> metrics.confirmationSaved(trade, Instant.now())).doesNotThrowAnyException();
    }
}
