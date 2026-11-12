package com.capstone.producer.sender;

import com.capstone.events.EventHeaders;
import com.capstone.events.Topics;
import com.capstone.events.logging.MdcContext;
import com.capstone.producer.generator.GeneratedRecord;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
public class TradeSender {

    private static final Logger log = LoggerFactory.getLogger(TradeSender.class);
    private final KafkaTemplate<String, String> kafka;
    private final MeterRegistry registry;

    public TradeSender(KafkaTemplate<String, String> kafka, MeterRegistry registry) {
        this.kafka = kafka;
        this.registry = registry;
    }

    public void sendAll(List<GeneratedRecord> records, Integer ratePerSec) throws InterruptedException {
        long intervalNanos = (ratePerSec == null || ratePerSec <= 0)
                ? 0 : 1_000_000_000L / ratePerSec;
        long nextSend = System.nanoTime();
        int sent = 0;
        for (GeneratedRecord r : records) {
            String scenario = r.scenario() == null ? "UNKNOWN" : r.scenario().name();
            Counter produced = registry.counter("trades.produced", "scenario", scenario);
            ProducerRecord<String, String> pr = new ProducerRecord<>(
                    Topics.TRADE_RAW, null, r.kafkaKey(), r.payloadJson(), toHeaders(r));
            try (var ignored = MdcContext.of(r.correlationId(), r.messageId())) {
                kafka.send(pr).whenComplete((res, ex) -> {
                    if (ex != null) {
                        log.error("Send failed messageId={} key={}: {}",
                                r.messageId(), pr.key(), ex.toString());
                    } else {
                        produced.increment();
                    }
                });
                sent++;
                if (sent % 100 == 0) {
                    log.info("Sent {}/{} messageId={} scenario={}",
                            sent, records.size(), r.messageId(), scenario);
                }
                if (intervalNanos > 0) {
                    nextSend += intervalNanos;
                    long wait = nextSend - System.nanoTime();
                    if (wait > 0) {
                        TimeUnit.NANOSECONDS.sleep(wait);
                    } else {
                        nextSend = System.nanoTime();
                    }
                }
            }
        }
        kafka.flush();
    }

    private static org.apache.kafka.common.header.Headers toHeaders(GeneratedRecord r) {
        RecordHeaders h = new RecordHeaders();
        put(h, EventHeaders.MESSAGE_ID, r.messageId());
        put(h, EventHeaders.CORRELATION_ID, r.correlationId());
        put(h, EventHeaders.EVENT_TYPE, r.eventType().name());
        put(h, EventHeaders.SCHEMA_VERSION, "capstone-fpml-json-1.0");
        put(h, EventHeaders.CREATED_TS, r.createdTimestamp().toString());
        if (r.simulateTimeout()) put(h, EventHeaders.SIMULATE_TIMEOUT, "true");
        return h;
    }

    private static void put(org.apache.kafka.common.header.Headers h, String k, String v) {
        if (v != null) h.add(k, v.getBytes(StandardCharsets.UTF_8));
    }
}
