package com.barclays.trade;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {
        "spring.kafka.listener.auto-startup=false",
        "app.couchdb.username=test-user",
        "app.couchdb.password=test-password",
        "KAFKA_BOOTSTRAP_SERVERS=broker-one:9092,broker-two:9092",
        "KAFKA_CONSUMER_GROUP_ID=backend-test-group"
})
class KafkaConfigurationTests {
    @Autowired
    private Environment environment;

    @Test
    void configuresKafkaUsingExplicitStringSerializationAndEnvironmentOverrides() {
        assertThat(environment.getProperty("spring.kafka.bootstrap-servers"))
                .isEqualTo("broker-one:9092,broker-two:9092");
        assertThat(environment.getProperty("spring.kafka.consumer.bootstrap-servers"))
                .isEqualTo("broker-one:9092,broker-two:9092");
        assertThat(environment.getProperty("spring.kafka.consumer.group-id"))
                .isEqualTo("backend-test-group");
        assertThat(environment.getProperty("spring.kafka.consumer.enable-auto-commit", Boolean.class))
                .isFalse();
        assertThat(environment.getProperty("spring.kafka.consumer.auto-offset-reset")).isEqualTo("earliest");
        assertThat(environment.getProperty("spring.kafka.consumer.key-deserializer"))
                .isEqualTo("org.apache.kafka.common.serialization.StringDeserializer");
        assertThat(environment.getProperty("spring.kafka.consumer.value-deserializer"))
                .isEqualTo("org.apache.kafka.common.serialization.StringDeserializer");
        assertThat(environment.getProperty("spring.kafka.producer.key-serializer"))
                .isEqualTo("org.apache.kafka.common.serialization.StringSerializer");
        assertThat(environment.getProperty("spring.kafka.producer.value-serializer"))
                .isEqualTo("org.apache.kafka.common.serialization.StringSerializer");
    }
}
