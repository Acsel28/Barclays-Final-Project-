package com.barclays.trade.controller;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestClient;

import java.util.Map;

@RestController
@RequestMapping("/api/v1/health")
public class CouchDbHealthController {

    private final RestClient couchDbRestClient;

    public CouchDbHealthController(RestClient couchDbRestClient) {
        this.couchDbRestClient = couchDbRestClient;
    }

    @GetMapping("/couchdb")
    public ResponseEntity<?> checkCouchDbConnection() {

        Map<?, ?> response = couchDbRestClient.get()
                .uri("/_up")
                .retrieve()
                .body(Map.class);

        return ResponseEntity.ok(
                Map.of(
                        "application", "UP",
                        "database", "UP",
                        "couchdbResponse", response
                )
        );
    }
}