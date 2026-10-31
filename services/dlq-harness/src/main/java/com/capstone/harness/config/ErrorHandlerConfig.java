package com.capstone.harness.config;

import com.capstone.events.Stages;
import com.capstone.events.error.ErrorHandlerFactory;
import com.capstone.events.logging.CorrelationIdRecordInterceptor;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;

/**
 * Stage-scoped error handling.
 *
 * IMPORTANT: @KafkaListener(errorHandler = "...") expects a
 * KafkaListenerErrorHandler (application-level), NOT a DefaultErrorHandler.
 * A DefaultErrorHandler is a CommonErrorHandler and must be installed on the
 * listener container factory. That is why this config builds a dedicated
 * factory and the listener references it via containerFactory = "...".
 */
@Configuration
public class ErrorHandlerConfig {

    @Bean(name = "ingestionErrorHandler")
    public DefaultErrorHandler ingestionErrorHandler(KafkaTemplate<String, String> dlqTemplate,
                                                     MeterRegistry registry) {
        return ErrorHandlerFactory.create(Stages.INGESTION, "dlq-harness", dlqTemplate, registry);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> ingestionListenerContainerFactory(
            ConsumerFactory<String, String> cf,
            CorrelationIdRecordInterceptor interceptor,
            DefaultErrorHandler ingestionErrorHandler) {

        var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();
        factory.setConsumerFactory(cf);
        factory.setConcurrency(3);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        factory.setRecordInterceptor(interceptor);
        factory.setCommonErrorHandler(ingestionErrorHandler);
        return factory;
    }
}
