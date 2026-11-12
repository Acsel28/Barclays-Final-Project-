package com.capstone.harness;

import com.capstone.events.EventHeaders;
import com.capstone.events.Topics;
import com.capstone.events.headers.HeaderBuilder;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@DirtiesContext
@EmbeddedKafka(partitions = 1,
        topics = {Topics.TRADE_RAW, Topics.DEADLETTER_TRADE},
        brokerProperties = {"auto.create.topics.enable=false"})
class RetryDlqIntegrationTest {

    @Autowired EmbeddedKafkaBroker broker;
    @Autowired KafkaTemplate<String, String> kafka;

    @Test
    void malformedJsonReachesDlqWithNamedHeaders() {
        var pr = new org.apache.kafka.clients.producer.ProducerRecord<>(
                Topics.TRADE_RAW, "MSG-X", "{not-json");
        pr.headers().add(EventHeaders.MESSAGE_ID, "MSG-X".getBytes());
        pr.headers().add(EventHeaders.CORRELATION_ID, "CORR-X".getBytes());
        pr.headers().add(EventHeaders.EVENT_TYPE, "NEW_TRADE".getBytes());
        kafka.send(pr);

        Map<String, Object> cfg = KafkaTestUtils.consumerProps("dlq-test", "false", broker);
        cfg.put(org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (Consumer<String, String> c = new DefaultKafkaConsumerFactory<>(
                cfg, new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            broker.consumeFromAnEmbeddedTopic(c, Topics.DEADLETTER_TRADE);
            ConsumerRecord<String, String> r = KafkaTestUtils.getSingleRecord(
                    c, Topics.DEADLETTER_TRADE, Duration.ofSeconds(15));

            assertThat(r.key()).isEqualTo("MSG-X");
            assertThat(HeaderBuilder.get(r.headers(), EventHeaders.FAILED_STAGE))
                    .isEqualTo("INGESTION");
            assertThat(HeaderBuilder.get(r.headers(), EventHeaders.ERROR_TYPE))
                    .isEqualTo("PERMANENT");
            assertThat(HeaderBuilder.get(r.headers(), EventHeaders.RETRY_COUNT))
                    .isEqualTo("0");
            assertThat(r.headers().lastHeader("kafka_dlt-original-topic")).isNotNull();
            assertThat(r.headers().lastHeader(EventHeaders.MESSAGE_ID)).isNotNull();
        }
    }
}
