package com.capstone.harness.config;

import com.capstone.events.idempotency.IdempotencyService;
import com.capstone.events.idempotency.InMemoryIdempotencyService;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class IdempotencyConfig {

    @Bean
    public IdempotencyService idempotencyService() {
        return new InMemoryIdempotencyService();
    }
}
