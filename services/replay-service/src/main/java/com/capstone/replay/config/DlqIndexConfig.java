package com.capstone.replay.config;

import com.capstone.events.logging.CorrelationIdRecordInterceptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * The DLQ index listener is a read-only projection of deadletter.trade.
 *
 * It deliberately does NOT use the shared DLQ error handler: a failure while
 * indexing must not republish the record to deadletter.trade (that would loop).
 * Failures are logged and skipped. AckMode.MANUAL + no acknowledge means the
 * replay-group never commits, so a restart re-scans the topic from earliest and
 * the in-memory index is rebuilt.
 */
@Configuration
public class DlqIndexConfig {

    private static final Logger log = LoggerFactory.getLogger(DlqIndexConfig.class);

    @Bean
    public DefaultErrorHandler dlqIndexErrorHandler() {
        DefaultErrorHandler handler = new DefaultErrorHandler(
                (record, ex) -> log.error("Failed to index DLQ record at offset {}: {}",
                        record.offset(), ex.toString()),
                new FixedBackOff(0L, 0L));
        handler.setAckAfterHandle(false);
        return handler;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> dlqIndexListenerContainerFactory(
            ConsumerFactory<String, String> cf,
            CorrelationIdRecordInterceptor interceptor,
            DefaultErrorHandler dlqIndexErrorHandler) {

        var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();
        factory.setConsumerFactory(cf);
        factory.setRecordInterceptor(interceptor);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        factory.setCommonErrorHandler(dlqIndexErrorHandler);
        return factory;
    }
}
