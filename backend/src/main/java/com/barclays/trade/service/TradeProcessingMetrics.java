package com.barclays.trade.service;

import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.IdempotencyRepository;
import com.barclays.trade.repository.TradeRepository;
import com.capstone.events.Stages;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.WeakHashMap;

/** Backend first raw consumption -> successful terminal document persistence; no producer/UI time. */
@Component
public class TradeProcessingMetrics {
    private static final Logger log = LoggerFactory.getLogger(TradeProcessingMetrics.class);
    private final IdempotencyRepository idempotency;
    private final TradeRepository trades;
    private final Timer confirmations;
    private final Timer exceptions;
    // Retry attempts may reuse a record before CouchDB is reachable; weak keys cannot retain retired records.
    private final Map<ConsumerRecord<?, ?>, Instant> firstSeen = Collections.synchronizedMap(new WeakHashMap<>());

    public TradeProcessingMetrics(IdempotencyRepository idempotency, TradeRepository trades, MeterRegistry registry) {
        this.idempotency = idempotency;
        this.trades = trades;
        confirmations = timer(registry, "CONFIRMATION");
        exceptions = timer(registry, "EXCEPTION");
    }

    private static Timer timer(MeterRegistry registry, String outcome) {
        return Timer.builder("trade.processing.e2e")
                .description("First backend raw consumption to persisted confirmation or exception")
                .tag("outcome", outcome)
                .minimumExpectedValue(Duration.ofMillis(1)).maximumExpectedValue(Duration.ofMinutes(5))
                .serviceLevelObjectives(Duration.ofSeconds(1), Duration.ofSeconds(2), Duration.ofSeconds(5),
                        Duration.ofSeconds(8), Duration.ofSeconds(10), Duration.ofSeconds(15),
                        Duration.ofSeconds(20), Duration.ofSeconds(30), Duration.ofSeconds(60))
                .publishPercentileHistogram().register(registry);
    }

    public Instant firstConsumed(ConsumerRecord<?, ?> record) {
        return firstSeen.computeIfAbsent(record, ignored -> Instant.now());
    }

    public void confirmationSaved(Trade trade, Instant persistedAt) {
        record(trade, "CONFIRMATION", persistedAt);
    }

    public void exceptionSaved(String tradeId, int version, Instant persistedAt) {
        try {
            Trade trade = trades.findById(tradeId);
            if (trade != null && trade.canonicalTerms().contractTerms() != null
                    && Integer.valueOf(version).equals(trade.canonicalTerms().contractTerms().version())) {
                record(trade, "EXCEPTION", persistedAt);
            }
        } catch (RuntimeException failure) { unavailable(failure); }
    }

    private void record(Trade trade, String outcome, Instant persistedAt) {
        try {
            var intake = idempotency.findById(IdempotencyService.documentId(trade.getMessageId(), Stages.INGESTION));
            if (intake == null || intake.getCreatedAt() == null) return;
            Duration elapsed = Duration.between(intake.getCreatedAt(), persistedAt);
            if (elapsed.isNegative()) {
                log.warn("Skipping negative processing duration messageId={} (check backend clock synchronization)", trade.getMessageId());
                return;
            }
            ("CONFIRMATION".equals(outcome) ? confirmations : exceptions).record(elapsed);
            log.info("trade_processing_timing messageId={} tradeId={} correlationId={} outcome={} intakeAt={} persistedAt={} elapsedMs={}",
                    trade.getMessageId(), trade.getTradeId(), trade.getCorrelationId(), outcome,
                    intake.getCreatedAt(), persistedAt, elapsed.toMillis());
        } catch (RuntimeException failure) { unavailable(failure); }
    }

    private static void unavailable(RuntimeException failure) {
        log.warn("Processing latency sample unavailable; business persistence remains authoritative: {}", failure.toString());
    }
}
