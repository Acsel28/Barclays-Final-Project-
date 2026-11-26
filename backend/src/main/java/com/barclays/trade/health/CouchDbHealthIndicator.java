package com.barclays.trade.health;

import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

/** Readiness probe for the existing CouchDB connection; reports no credentials or response body. */
@Component("couchDb")
public class CouchDbHealthIndicator implements HealthIndicator {
    private static final java.util.List<String> REQUIRED_DATABASES = java.util.List.of(
            "trades", "exceptions", "confirmations", "workitems", "reference_data", "audit", "idempotency");
    private final RestClient couchDb;

    public CouchDbHealthIndicator(RestClient couchDbRestClient) {
        this.couchDb = couchDbRestClient;
    }

    @Override
    public Health health() {
        try {
            couchDb.get().uri("/_up").retrieve().toBodilessEntity();
            for (String database : REQUIRED_DATABASES) {
                couchDb.get().uri("/{database}", database).retrieve().toBodilessEntity();
            }
            return Health.up().withDetail("service", "CouchDB").build();
        } catch (Exception failure) {
            return Health.down().withDetail("service", "CouchDB")
                    .withDetail("failure", failure.getClass().getSimpleName()).build();
        }
    }
}
