package com.barclays.trade.service;

import com.capstone.events.EventHeaders;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

import java.nio.charset.StandardCharsets;

/** Implements the phase-0 test-only first-delivery timeout using the persistent claim attempt counter. */
final class Phase0RetrySimulation {
    private Phase0RetrySimulation() {}

    static void failFirstAttemptIfRequested(ConsumerRecord<?, ?> record,
                                            IdempotencyService.ClaimResult claimResult,
                                            String stage) {
        Header header = record.headers().lastHeader(EventHeaders.SIMULATE_TIMEOUT);
        if (header == null || !"true".equalsIgnoreCase(new String(header.value(), StandardCharsets.UTF_8))) return;
        if (claimResult.status() != null && claimResult.status().attemptCount() == 1) {
            throw new TransientIngestionException("Phase-0 simulateTimeout requested first-attempt retry.", stage);
        }
    }
}
