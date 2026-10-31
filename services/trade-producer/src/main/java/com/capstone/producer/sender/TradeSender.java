package com.capstone.producer.sender;

import com.capstone.events.EventHeaders;
import com.capstone.events.Topics;
import com.capstone.producer.generator.GeneratedRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.List;

@Component
public class TradeSender {

    private static final Logger log = LoggerFactory.getLogger(TradeSender.class);
    private final KafkaTemplate<String, String> kafka;

    public TradeSender(KafkaTemplate<String, String> kafka) { this.kafka = kafka; }

    public void sendAll(List<GeneratedRecord> records, Integer ratePerSec) throws InterruptedException {
        long sleepMs = (ratePerSec == null || ratePerSec <= 0) ? 0 : 1000L / ratePerSec;
        int sent = 0;
        for (GeneratedRecord r : records) {
            ProducerRecord<String, String> pr = new ProducerRecord<>(
                    Topics.TRADE_RAW, null, r.kafkaKey(), r.payloadJson(), toHeaders(r));
            kafka.send(pr).whenComplete((res, ex) -> {
                if (ex != null) log.error("Send failed key={}: {}", pr.key(), ex.toString());
            });
            sent++;
            if (sent % 100 == 0) log.info("Sent {}/{}", sent, records.size());
            if (sleepMs > 0) Thread.sleep(sleepMs);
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
