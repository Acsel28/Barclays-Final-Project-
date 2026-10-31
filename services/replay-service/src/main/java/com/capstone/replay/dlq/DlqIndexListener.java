package com.capstone.replay.dlq;

import com.capstone.events.EventHeaders;
import com.capstone.events.Topics;
import com.capstone.events.headers.HeaderBuilder;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

@Component
public class DlqIndexListener {

    private static final Logger log = LoggerFactory.getLogger(DlqIndexListener.class);
    private static final String DLT_PREFIX = "kafka_dlt-";

    private final DlqIndex index;

    public DlqIndexListener(DlqIndex index) { this.index = index; }

    @KafkaListener(
            topics = Topics.DEADLETTER_TRADE,
            groupId = "replay-group",
            containerFactory = "dlqIndexListenerContainerFactory"
    )
    public void onDlqRecord(ConsumerRecord<String, String> record) {
        var headers = record.headers();
        String messageId = HeaderBuilder.get(headers, EventHeaders.MESSAGE_ID);
        if (messageId == null) {
            log.warn("DLQ record without messageId at offset {}", record.offset());
            return;
        }

        Map<String, String> all = new LinkedHashMap<>();
        for (Header header : headers) {
            if (header.key().startsWith(DLT_PREFIX)) {
                continue; // framework headers, may contain binary values
            }
            all.put(header.key(),
                    header.value() == null ? "" : new String(header.value(), StandardCharsets.UTF_8));
        }

        DlqEntry entry = new DlqEntry(
                messageId,
                record.key(),
                record.value(),
                nvl(HeaderBuilder.get(headers, EventHeaders.ORIGINAL_TOPIC), Topics.TRADE_RAW),
                parseInt(HeaderBuilder.get(headers, EventHeaders.ORIGINAL_PARTITION)),
                parseLong(HeaderBuilder.get(headers, EventHeaders.ORIGINAL_OFFSET)),
                HeaderBuilder.get(headers, EventHeaders.FAILED_STAGE),
                HeaderBuilder.get(headers, EventHeaders.FAILED_BY_SERVICE),
                nvl(HeaderBuilder.get(headers, EventHeaders.ERROR_TYPE), "TRANSIENT"),
                HeaderBuilder.get(headers, EventHeaders.ERROR_CLASS),
                HeaderBuilder.get(headers, EventHeaders.ERROR_MESSAGE),
                parseInt(HeaderBuilder.get(headers, EventHeaders.RETRY_COUNT)),
                parseInstant(HeaderBuilder.get(headers, EventHeaders.FIRST_FAILURE_TS)),
                record.partition(),
                record.offset(),
                record.timestamp() > 0 ? Instant.ofEpochMilli(record.timestamp()) : Instant.now(),
                all
        );
        index.add(entry);
        log.info("DLQ indexed messageId={} dlqPartition={} dlqOffset={} errorType={}",
                messageId, record.partition(), record.offset(), entry.errorType());
    }

    private static String nvl(String value, String fallback) {
        return value == null ? fallback : value;
    }

    private static int parseInt(String value) {
        if (value == null || value.isBlank()) return 0;
        try { return Integer.parseInt(value); } catch (NumberFormatException e) { return 0; }
    }

    private static long parseLong(String value) {
        if (value == null || value.isBlank()) return 0L;
        try { return Long.parseLong(value); } catch (NumberFormatException e) { return 0L; }
    }

    private static Instant parseInstant(String value) {
        if (value == null || value.isBlank()) return null;
        try { return Instant.parse(value); } catch (Exception e) { return null; }
    }
}
