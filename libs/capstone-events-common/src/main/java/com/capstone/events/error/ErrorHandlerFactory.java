package com.capstone.events.error;

import com.capstone.events.EventHeaders;
import com.capstone.events.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.util.backoff.ExponentialBackOff;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

/**
 * Builds a DefaultErrorHandler that:
 *  - retries transient exceptions 3 times (1s, 2s, 4s)
 *  - skips retries for PermanentProcessingException + DeserializationException
 *  - publishes to deadletter.trade with our named diagnostic headers
 *    (Spring's kafka_dlt-* headers are kept alongside — do NOT strip them)
 */
public final class ErrorHandlerFactory {

    private static final Logger log = LoggerFactory.getLogger(ErrorHandlerFactory.class);
    private static final int MAX_RETRIES = 3;

    private ErrorHandlerFactory() {}

    public static DefaultErrorHandler create(String stage, String serviceName,
                                             KafkaTemplate<String, String> dlqTemplate) {

        var backoff = new ExponentialBackOff(1000L, 2.0); // 1s, 2s, 4s
        backoff.setMaxInterval(4000L);
        // 1s + 2s + 4s = 7s. Once elapsed, ExponentialBackOff returns STOP,
        // which gives exactly MAX_RETRIES(3) retries (Spring Kafka has no setMaxRetries()).
        backoff.setMaxElapsedTime(7000L);

        var recoverer = new DeadLetterPublishingRecoverer(
                dlqTemplate,
                (record, ex) -> new TopicPartition(Topics.DEADLETTER_TRADE, -1));

        // Spring adds kafka_dlt-* automatically (appendOriginalHeaders default = true).
        // We add OUR named headers on top of them via a custom headers function.
        recoverer.setHeadersFunction((record, ex) -> buildDlqHeaders(record, ex, stage, serviceName));

        var handler = new DefaultErrorHandler(recoverer, backoff);
        handler.addNotRetryableExceptions(
                PermanentProcessingException.class,
                DeserializationException.class,
                org.springframework.messaging.converter.MessageConversionException.class);
        handler.setCommitRecovered(true); // commit offset once the DLQ publish succeeds

        handler.setRetryListeners((record, ex, deliveryAttempt) ->
                log.warn("Retry attempt {} for messageId={} stage={} cause={}",
                        deliveryAttempt,
                        headerAsString(record.headers(), EventHeaders.MESSAGE_ID),
                        stage, ex.toString()));

        return handler;
    }

    private static Headers buildDlqHeaders(ConsumerRecord<?, ?> record, Exception ex,
                                           String stage, String serviceName) {
        Headers out = new RecordHeaders();
        Instant now = Instant.now();
        boolean permanent = ex instanceof PermanentProcessingException
                || ex instanceof DeserializationException
                || ex.getCause() instanceof DeserializationException;

        put(out, EventHeaders.FAILED_STAGE, stage);
        put(out, EventHeaders.FAILED_BY_SERVICE, serviceName);
        put(out, EventHeaders.ERROR_TYPE, permanent ? "PERMANENT" : "TRANSIENT");
        put(out, EventHeaders.ERROR_CLASS, ex.getClass().getName());
        put(out, EventHeaders.ERROR_MESSAGE, truncate(ex.getMessage(), 500));
        put(out, EventHeaders.RETRY_COUNT, String.valueOf(permanent ? 0 : MAX_RETRIES));
        put(out, EventHeaders.FIRST_FAILURE_TS, now.toString());
        put(out, EventHeaders.ORIGINAL_TOPIC, record.topic());
        put(out, EventHeaders.ORIGINAL_PARTITION, String.valueOf(record.partition()));
        put(out, EventHeaders.ORIGINAL_OFFSET, String.valueOf(record.offset()));
        return out;
    }

    private static void put(Headers h, String k, String v) {
        if (v != null) h.add(k, v.getBytes(StandardCharsets.UTF_8));
    }

    private static String headerAsString(Headers h, String key) {
        var hd = h.lastHeader(key);
        return hd == null ? null : new String(hd.value(), StandardCharsets.UTF_8);
    }

    private static String truncate(String s, int max) {
        if (s == null) return null;
        return s.length() <= max ? s : s.substring(0, max);
    }
}
