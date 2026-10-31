package com.capstone.events.logging;

import com.capstone.events.EventHeaders;
import com.capstone.events.headers.HeaderBuilder;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.MDC;
import org.springframework.kafka.listener.RecordInterceptor;

/**
 * Puts correlationId (and messageId) into MDC for the duration of each record.
 * Any log line emitted while processing will carry them automatically.
 */
public class CorrelationIdRecordInterceptor implements RecordInterceptor<String, String> {

    @Override
    public ConsumerRecord<String, String> intercept(ConsumerRecord<String, String> record,
                                                    Consumer<String, String> consumer) {
        String corrId = HeaderBuilder.get(record.headers(), EventHeaders.CORRELATION_ID);
        String msgId  = HeaderBuilder.get(record.headers(), EventHeaders.MESSAGE_ID);
        if (corrId != null) MDC.put("correlationId", corrId);
        if (msgId  != null) MDC.put("messageId", msgId);
        return record;
    }

    @Override
    public void afterRecord(ConsumerRecord<String, String> record, Consumer<String, String> consumer) {
        MDC.remove("correlationId");
        MDC.remove("messageId");
    }
}
