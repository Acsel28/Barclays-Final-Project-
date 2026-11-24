package com.barclays.trade.service;

import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.TradeRepository;
import com.capstone.events.Topics;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Bounded CouchDB scan and at-least-once publisher for embedded trade pipeline outbox intents. */
@Component
@ConditionalOnProperty(prefix = "app.outbox", name = "enabled", havingValue = "true", matchIfMissing = true)
public class TradeAcceptedOutboxPublisher {
    private static final Logger log = LoggerFactory.getLogger(TradeAcceptedOutboxPublisher.class);
    @org.springframework.beans.factory.annotation.Autowired
    private TradeProcessingMetrics metrics;
    private final TradeRepository trades;
    private final TradeOutboxService outbox;
    private final KafkaTemplate<String, String> kafka;
    private final int batchSize;
    private final Duration sendTimeout;
    private final AtomicBoolean polling = new AtomicBoolean();
    private String cursor = "0";
    private java.util.concurrent.ExecutorService workers;

    @org.springframework.beans.factory.annotation.Autowired
    void configureWorkers(@Value("${app.outbox.workers:3}") int count) {
        if (count < 1) throw new IllegalArgumentException("Outbox workers must be positive.");
        if (count > 1) workers = java.util.concurrent.Executors.newFixedThreadPool(count);
    }

    @jakarta.annotation.PreDestroy
    void stopWorkers() {
        if (workers == null) return;
        workers.shutdown();
        try {
            if (!workers.awaitTermination(30, TimeUnit.SECONDS)) workers.shutdownNow();
        } catch (InterruptedException interrupted) {
            workers.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    public TradeAcceptedOutboxPublisher(TradeRepository trades, TradeOutboxService outbox,
                                        KafkaTemplate<String, String> kafka,
                                        @Value("${app.outbox.batch-size:100}") int batchSize,
                                        @Value("${app.outbox.send-timeout:10s}") Duration sendTimeout) {
        if (batchSize < 1) throw new IllegalArgumentException("Outbox batch size must be positive.");
        this.trades = trades;
        this.outbox = outbox;
        this.kafka = kafka;
        this.batchSize = batchSize;
        this.sendTimeout = sendTimeout;
    }

    @Scheduled(fixedDelayString = "${app.outbox.poll-interval:1s}")
    public void poll() {
        if (!polling.compareAndSet(false, true)) return;
        try {
            // Drain a bounded number of changed-document pages instead of sleeping between historical pages.
            // Restart from zero reconstructs pending work; no database checkpoint/schema is required.
            for (int pageNumber = 0; pageNumber < 20; pageNumber++) {
                TradeRepository.Changes page = trades.findOutboxChanges(cursor, batchSize);
                if (workers == null) {
                    for (Trade trade : page.trades()) if (!publishTrade(trade)) return;
                } else {
                    // Only different trades run in parallel; await every durable publication before checkpointing.
                    var acknowledged = new java.util.concurrent.ConcurrentHashMap<String, java.util.List<Trade.OutboxIntent>>();
                    var results = page.trades().stream().map(trade ->
                            java.util.concurrent.CompletableFuture.supplyAsync(() -> sendTrade(trade, acknowledged), workers)).toList();
                    java.util.concurrent.CompletableFuture.allOf(
                            results.toArray(java.util.concurrent.CompletableFuture[]::new)).join();
                    var marked = outbox.markPublishedBatch(acknowledged);
                    if (metrics != null) for (var publication : marked.published()) {
                        acknowledged.get(publication.tradeId()).stream()
                                .filter(intent -> publication.eventId().equals(intent.getEventId())).findFirst()
                                .ifPresent(intent -> metrics.outboxPublished(intent, publication.confirmedAt()));
                    }
                    if (!marked.complete() || results.stream().anyMatch(result -> !result.join())) return;
                }
                cursor = page.lastSequence();
                if (page.exhausted()) break;
            }
        } catch (RuntimeException failure) {
            log.warn("Outbox scan failed; pending intents will be retried: {}", failure.toString());
        } finally {
            polling.set(false);
        }
    }

    private boolean publishTrade(Trade trade) {
        if (trade.getOutbox() == null) return true;
        for (Trade.OutboxIntent intent : trade.getOutbox()) {
            if (intent.getStatus() == Trade.OutboxIntent.Status.PENDING && !publish(trade, intent)) return false;
        }
        return true;
    }

    private boolean sendTrade(Trade trade, java.util.Map<String, java.util.List<Trade.OutboxIntent>> acknowledged) {
        if (trade.getOutbox() == null) return true;
        for (var intent : trade.getOutbox()) {
            if (intent.getStatus() != Trade.OutboxIntent.Status.PENDING) continue;
            if (!publish(trade, intent, false)) return false;
            acknowledged.computeIfAbsent(trade.getTradeId(), ignored -> new java.util.ArrayList<>()).add(intent);
        }
        return true;
    }

    private boolean publish(Trade trade, Trade.OutboxIntent intent) { return publish(trade, intent, true); }

    private boolean publish(Trade trade, Trade.OutboxIntent intent, boolean markImmediately) {
        try {
            if (!(Topics.TRADE_ACCEPTED.equals(intent.getTopic()) || Topics.TRADE_ENRICHED.equals(intent.getTopic())
                    || Topics.STP_VALIDATED.equals(intent.getTopic())
                    || Topics.CONFIRMATION_GENERATED.equals(intent.getTopic())
                    || Topics.EXCEPTION_CREATED.equals(intent.getTopic())
                    || Topics.EXCEPTION_CLASSIFIED.equals(intent.getTopic())
                    || Topics.WORKITEM_LINKED.equals(intent.getTopic())
                    || Topics.MANUAL_REVIEW_REQUIRED.equals(intent.getTopic()))
                    || intent.getKey() == null
                    || !intent.getKey().equals(trade.getTradeId())) {
                throw new IllegalStateException("Outbox intent does not match an allowed trade topic/key.");
            }
            RecordHeaders headers = new RecordHeaders();
            intent.getHeaders().forEach((name, value) -> headers.add(new RecordHeader(name,
                    value.getBytes(StandardCharsets.UTF_8))));
            ProducerRecord<String, String> record = new ProducerRecord<>(intent.getTopic(),
                    null, intent.getKey(), intent.getPayload(), headers);
            kafka.send(record).get(sendTimeout.toMillis(), TimeUnit.MILLISECONDS);
            if (markImmediately) {
                outbox.markPublished(trade.getTradeId(), intent.getEventId());
                if (metrics != null) metrics.outboxPublished(intent, java.time.Instant.now());
            }
            return true;
        } catch (Exception failure) {
            try { outbox.recordFailure(trade.getTradeId(), intent.getEventId(), failure.toString()); }
            catch (RuntimeException persistenceFailure) {
                log.warn("Could not record outbox publication failure eventId={}: {}",
                        intent.getEventId(), persistenceFailure.toString());
            }
            log.warn("Outbox event remains pending eventId={}: {}", intent.getEventId(), failure.toString());
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            return false;
        }
    }
}
