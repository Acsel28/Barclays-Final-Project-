package com.barclays.trade.config;

import com.barclays.trade.service.PermanentIngestionException;
import com.capstone.events.EventHeaders;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

@Configuration
@EnableScheduling
public class KafkaIngestionConfig {
    /** Stable metric tags only: consumer groups, contracts and acknowledgement behaviour are unchanged. */
    @Bean
    org.springframework.kafka.config.ContainerCustomizer<Object, Object,
            org.springframework.kafka.listener.ConcurrentMessageListenerContainer<Object, Object>> stageMetrics(
            com.barclays.trade.service.TradeProcessingMetrics metrics) {
        var stages = java.util.Map.of("ingestion-group", Stages.INGESTION,
                "enrichment-group", Stages.ENRICHMENT, "stp-group", Stages.STP_VALIDATION,
                "confirmation-group", Stages.CONFIRMATION, "exception-group", Stages.EXCEPTION_CREATION,
                "classification-group", Stages.CLASSIFICATION, "workitem-group", Stages.WORKITEM_LINKING);
        return container -> {
            String stage = stages.get(container.getContainerProperties().getGroupId());
            if (stage == null) return;
            var tags = new java.util.HashMap<>(container.getContainerProperties().getMicrometerTags());
            tags.put("stage", stage);
            container.getContainerProperties().setMicrometerTags(tags);
            container.setRecordInterceptor(new org.springframework.kafka.listener.RecordInterceptor<>() {
                @Override public ConsumerRecord<Object, Object> intercept(ConsumerRecord<Object, Object> record,
                        org.apache.kafka.clients.consumer.Consumer<Object, Object> consumer) {
                    metrics.arrived(record, stage);
                    return record;
                }
                @Override public void afterRecord(ConsumerRecord<Object, Object> record,
                        org.apache.kafka.clients.consumer.Consumer<Object, Object> consumer) {
                    metrics.clearArrival();
                }
            });
        };
    }

    @Bean
    CommonErrorHandler ingestionErrorHandler(KafkaTemplate<String, String> kafkaTemplate) {
        FirstFailureTimestampTracker firstFailures = new FirstFailureTimestampTracker(Instant::now);
        ConsumerRecordRecoverer recoverer = deadLetterRecoverer(kafkaTemplate, firstFailures);
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(3);
        backOff.setInitialInterval(1_000L);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(4_000L);
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(PermanentIngestionException.class);
        handler.setAckAfterHandle(true);
        handler.setCommitRecovered(true);
        handler.setRetryListeners(firstFailures);
        return handler;
    }

    static ConsumerRecordRecoverer deadLetterRecoverer(KafkaTemplate<String, String> kafkaTemplate) {
        return deadLetterRecoverer(kafkaTemplate, new FirstFailureTimestampTracker(Instant::now));
    }

    static ConsumerRecordRecoverer deadLetterRecoverer(KafkaTemplate<String, String> kafkaTemplate,
                                                        FirstFailureTimestampTracker firstFailures) {
        return (record, failure) -> publishDeadLetter(kafkaTemplate, record, failure,
                firstFailures.timestampFor(record));
    }

    static void publishDeadLetter(KafkaTemplate<String, String> kafka,
                                          ConsumerRecord<?, ?> record, Exception failure) {
        publishDeadLetter(kafka, record, failure, Instant.now().toString());
    }

    private static void publishDeadLetter(KafkaTemplate<String, String> kafka,
                                          ConsumerRecord<?, ?> record, Exception failure,
                                          String firstFailureTimestamp) {
        boolean permanent = hasPermanentCause(failure);
        RecordHeaders headers = new RecordHeaders(record.headers());
        add(headers, EventHeaders.RETRY_COUNT, permanent ? "0" : "3");
        if (headers.lastHeader(EventHeaders.FIRST_FAILURE_TS) == null) {
            add(headers, EventHeaders.FIRST_FAILURE_TS, firstFailureTimestamp);
        }
        Throwable diagnostic = rootCause(failure);
        add(headers, EventHeaders.ERROR_CLASS, diagnostic.getClass().getName());
        add(headers, EventHeaders.ERROR_MESSAGE, truncate(diagnostic.getMessage()));
        add(headers, EventHeaders.ERROR_TYPE, permanent ? "PERMANENT" : "TRANSIENT");
        add(headers, EventHeaders.ORIGINAL_TOPIC, record.topic());
        add(headers, EventHeaders.ORIGINAL_PARTITION, Integer.toString(record.partition()));
        add(headers, EventHeaders.ORIGINAL_OFFSET, Long.toString(record.offset()));
        add(headers, EventHeaders.FAILED_BY_SERVICE, "trade-backend");
        add(headers, EventHeaders.FAILED_STAGE, failedStage(failure));
        add(headers, "kafka_dlt-original-topic", record.topic());
        add(headers, "kafka_dlt-original-partition", Integer.toString(record.partition()));
        add(headers, "kafka_dlt-original-offset", Long.toString(record.offset()));
        add(headers, "kafka_dlt-original-timestamp", Long.toString(record.timestamp()));
        add(headers, "kafka_dlt-original-timestamp-type", record.timestampType().name());
        add(headers, "kafka_dlt-original-consumer-group", consumerGroup(failedStage(failure)));
        add(headers, "kafka_dlt-exception-fqcn", diagnostic.getClass().getName());
        add(headers, "kafka_dlt-exception-cause-fqcn", rootCause(failure).getClass().getName());
        add(headers, "kafka_dlt-exception-message", truncate(diagnostic.getMessage()));
        add(headers, "kafka_dlt-exception-stacktrace", stackTrace(failure));

        String key = record.key() == null ? header(headers, EventHeaders.MESSAGE_ID) : String.valueOf(record.key());
        @SuppressWarnings("unchecked")
        ProducerRecord<String, String> deadLetter = new ProducerRecord<>(Topics.DEADLETTER_TRADE,
                null, key, (String) record.value(), headers);
        try {
            kafka.send(deadLetter).get(10, TimeUnit.SECONDS);
        } catch (Exception sendFailure) {
            throw new IllegalStateException("Could not durably publish permanent/transient failure to deadletter.trade.",
                    sendFailure);
        }
    }

    private static boolean hasPermanentCause(Throwable failure) {
        for (Throwable current = failure; current != null; current = current.getCause()) {
            if (current instanceof PermanentIngestionException) return true;
        }
        return false;
    }

    private static String failedStage(Throwable failure) {
        for (Throwable current = failure; current != null; current = current.getCause()) {
            if (current instanceof PermanentIngestionException permanent) return permanent.failedStage();
            if (current instanceof com.barclays.trade.service.TransientIngestionException transientFailure) {
                return transientFailure.failedStage();
            }
        }
        return Stages.INGESTION;
    }

    private static String consumerGroup(String stage) {
        if (Stages.ENRICHMENT.equals(stage)) return "enrichment-group";
        if (Stages.STP_VALIDATION.equals(stage)) return "stp-group";
        if (Stages.CONFIRMATION.equals(stage)) return "confirmation-group";
        if (Stages.EXCEPTION_CREATION.equals(stage)) return "exception-group";
        if (Stages.CLASSIFICATION.equals(stage)) return "classification-group";
        if (Stages.WORKITEM_LINKING.equals(stage)) return "workitem-group";
        return "ingestion-group";
    }

    private static Throwable rootCause(Throwable failure) {
        Throwable root = failure;
        while (root.getCause() != null && root.getCause() != root) root = root.getCause();
        return root;
    }

    private static String header(Headers headers, String name) {
        var header = headers.lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private static void add(Headers headers, String name, String value) {
        if (value != null) headers.add(new RecordHeader(name, value.getBytes(StandardCharsets.UTF_8)));
    }

    private static String truncate(String value) {
        if (value == null) return "Processing failed.";
        return value.length() <= 500 ? value : value.substring(0, 500);
    }

    private static String stackTrace(Throwable failure) {
        StringWriter output = new StringWriter();
        failure.printStackTrace(new PrintWriter(output));
        return output.toString();
    }

    /** Keeps only timestamps for records currently being retried by this error handler instance. */
    static final class FirstFailureTimestampTracker implements RetryListener {
        private final ConcurrentMap<RecordIdentity, String> timestamps = new ConcurrentHashMap<>();
        private final Supplier<Instant> clock;

        FirstFailureTimestampTracker(Supplier<Instant> clock) { this.clock = clock; }

        @Override
        public void failedDelivery(ConsumerRecord<?, ?> record, Exception failure, int deliveryAttempt) {
            if (record.headers().lastHeader(EventHeaders.FIRST_FAILURE_TS) == null) {
                timestamps.putIfAbsent(RecordIdentity.from(record), clock.get().toString());
            }
        }

        String timestampFor(ConsumerRecord<?, ?> record) {
            var existing = record.headers().lastHeader(EventHeaders.FIRST_FAILURE_TS);
            if (existing != null) return new String(existing.value(), StandardCharsets.UTF_8);
            return timestamps.computeIfAbsent(RecordIdentity.from(record), ignored -> clock.get().toString());
        }

        @Override
        public void recovered(ConsumerRecord<?, ?> record, Exception failure) {
            timestamps.remove(RecordIdentity.from(record));
        }

        private record RecordIdentity(String topic, int partition, long offset) {
            static RecordIdentity from(ConsumerRecord<?, ?> record) {
                return new RecordIdentity(record.topic(), record.partition(), record.offset());
            }
        }
    }
}
