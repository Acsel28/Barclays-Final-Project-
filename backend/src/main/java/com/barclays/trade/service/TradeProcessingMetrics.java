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
    private final MeterRegistry registry;
    private final java.util.concurrent.ConcurrentMap<String, Timer> hops = new java.util.concurrent.ConcurrentHashMap<>();
    private final ThreadLocal<Delivery> delivery = new ThreadLocal<>();
    private record Delivery(ConsumerRecord<?, ?> record, String stage, Instant arrivedAt) {}
    private final Timer confirmations;
    private final Timer exceptions;
    // Retry attempts may reuse a record before CouchDB is reachable; weak keys cannot retain retired records.
    private final Map<ConsumerRecord<?, ?>, Instant> firstSeen = Collections.synchronizedMap(new WeakHashMap<>());

    public TradeProcessingMetrics(IdempotencyRepository idempotency, TradeRepository trades, MeterRegistry registry) {
        this.registry = registry;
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

    /** Capture listener entry before validation/claim I/O, without changing the Kafka event. */
    public void arrived(ConsumerRecord<?, ?> record, String stage) {
        Instant arrival = Instant.now();
        firstSeen.putIfAbsent(record, arrival);
        delivery.set(new Delivery(record, stage, arrival));
    }

    /** Queue samples belong to first acquired stage claims; retries/replays/completed duplicates do not add one. */
    public void firstClaim(com.barclays.trade.model.IdempotencyRecord claim) {
        Delivery current = delivery.get();
        if (current == null || claim.getAttemptCount() != 1 || Stages.INGESTION.equals(claim.getStage())
                || !claim.getStage().equals(current.stage()) || current.record().timestamp() < 0) return;
        var header = current.record().headers().lastHeader(com.capstone.events.EventHeaders.MESSAGE_ID);
        if (header == null || !claim.getMessageId().equals(new String(header.value(), java.nio.charset.StandardCharsets.UTF_8))) return;
        observeHop("trade.kafka.wait", "stage", current.stage(),
                Duration.between(Instant.ofEpochMilli(current.record().timestamp()), current.arrivedAt()));
    }

    public void clearArrival() { delivery.remove(); }

    /** Creation -> broker ack + durable publication flag. Not an additive partition of listener/E2E time. */
    public void outboxPublished(Trade.OutboxIntent intent, Instant publishedAt) {
        if (intent.getCreatedAt() == null) return;
        observeHop("trade.outbox.residence", "topic", intent.getTopic(),
                Duration.between(intent.getCreatedAt(), publishedAt));
    }

    /** Monotonic execution timer for real work, not no-op PASS/FAIL branch listeners. */
    public <T> T measureStage(String stage, java.util.function.Supplier<T> work) {
        Timer timer;
        try {
            timer = hops.computeIfAbsent("execution:" + stage, ignored ->
                    Timer.builder("trade.processing.stage").tag("stage", stage)
                            .minimumExpectedValue(Duration.ofNanos(1000))
                            .maximumExpectedValue(Duration.ofMinutes(1)).publishPercentileHistogram()
                            .register(registry));
        } catch (RuntimeException failure) { unavailable(failure); return work.get(); }
        return timer.record(work);
    }

    private void observeHop(String metric, String tag, String value, Duration duration) {
        if (duration.isNegative()) return;
        try {
            hops.computeIfAbsent(metric + ":" + value, ignored -> Timer.builder(metric)
                    .tag(tag, value).minimumExpectedValue(Duration.ofMillis(1))
                    .maximumExpectedValue(Duration.ofMinutes(5)).publishPercentileHistogram()
                    .register(registry)).record(duration);
        } catch (RuntimeException failure) { unavailable(failure); }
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
