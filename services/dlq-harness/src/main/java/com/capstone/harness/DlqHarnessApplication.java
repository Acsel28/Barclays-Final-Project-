package com.capstone.harness;

import com.capstone.events.config.KafkaConsumerConfig;
import com.capstone.events.config.KafkaProducerConfig;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;

@SpringBootApplication
@Import({KafkaProducerConfig.class, KafkaConsumerConfig.class})
public class DlqHarnessApplication {
    public static void main(String[] args) {
        SpringApplication.run(DlqHarnessApplication.class, args);
    }
}
