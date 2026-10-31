package com.capstone.events.config;

import com.capstone.events.logging.CorrelationIdRecordInterceptor;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;

import java.util.HashMap;
import java.util.Map;

/**
 * Contract §7.
 * NOTE: this factory has NO error handler by default. For each stage, build a
 * dedicated ConcurrentKafkaListenerContainerFactory with the stage-scoped
 * DefaultErrorHandler installed via setCommonErrorHandler(...), then reference
 * it from the listener:
 *
 *   @Bean
 *   public ConcurrentKafkaListenerContainerFactory<String,String> ingestionListenerContainerFactory(
 *           ConsumerFactory<String,String> cf, CorrelationIdRecordInterceptor interceptor,
 *           DefaultErrorHandler ingestionErrorHandler) {
 *       var f = new ConcurrentKafkaListenerContainerFactory<String,String>();
 *       f.setConsumerFactory(cf);
 *       f.setRecordInterceptor(interceptor);
 *       f.setCommonErrorHandler(ingestionErrorHandler);
 *       return f;
 *   }
 *
 *   @KafkaListener(topics = Topics.TRADE_RAW, groupId = "ingestion-group",
 *                  containerFactory = "ingestionListenerContainerFactory")
 *
 * Do NOT use @KafkaListener(errorHandler = "...") for this: that attribute
 * expects a KafkaListenerErrorHandler, not a DefaultErrorHandler.
 */
@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    @Bean
    @ConditionalOnMissingBean
    public ConsumerFactory<String, String> consumerFactory() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        cfg.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        cfg.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        cfg.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        cfg.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        cfg.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        cfg.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
        return new DefaultKafkaConsumerFactory<>(cfg);
    }

    @Bean
    @ConditionalOnMissingBean
    public CorrelationIdRecordInterceptor correlationIdRecordInterceptor() {
        return new CorrelationIdRecordInterceptor();
    }

    @Bean
    @ConditionalOnMissingBean
    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
            ConsumerFactory<String, String> cf,
            CorrelationIdRecordInterceptor interceptor) {

        var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();
        factory.setConsumerFactory(cf);
        factory.setConcurrency(3);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        factory.setRecordInterceptor(interceptor);
        // Deliberately NO commonErrorHandler — each listener references its own per-stage handler.
        return factory;
    }
}
