package com.capstone.replay;

import com.capstone.events.config.KafkaConsumerConfig;
import com.capstone.events.config.KafkaProducerConfig;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;

@SpringBootApplication
@Import({KafkaProducerConfig.class, KafkaConsumerConfig.class})
public class ReplayServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(ReplayServiceApplication.class, args);
    }
}
