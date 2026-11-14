package com.barclays.trade.health;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Bounded broker connectivity check used by the readiness probe. */
@Component("kafkaBroker")
public class KafkaBrokerHealthIndicator implements HealthIndicator {
    private final String bootstrapServers;

    public KafkaBrokerHealthIndicator(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    @Override
    public Health health() {
        var settings = Map.<String, Object>of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 1500,
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 2000);
        try (AdminClient admin = AdminClient.create(settings)) {
            String clusterId = admin.describeCluster().clusterId().get(2, TimeUnit.SECONDS);
            return Health.up().withDetail("service", "Kafka")
                    .withDetail("clusterId", clusterId == null ? "available" : clusterId).build();
        } catch (Exception failure) {
            return Health.down().withDetail("service", "Kafka")
                    .withDetail("failure", failure.getClass().getSimpleName()).build();
        }
    }
}
