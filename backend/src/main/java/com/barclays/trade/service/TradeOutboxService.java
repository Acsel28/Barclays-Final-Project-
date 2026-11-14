package com.barclays.trade.service;

import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.TradeRepository;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClientResponseException;

import java.time.Instant;

/** Revision-safe mutations of outbox intents embedded in authoritative trade documents. */
@Service
public class TradeOutboxService {
    private static final int MAX_CAS_ATTEMPTS = 8;
    private final TradeRepository trades;

    public TradeOutboxService(TradeRepository trades) { this.trades = trades; }

    public void markPublished(String tradeId, String eventId) { update(tradeId, eventId, null, true); }
    public void recordFailure(String tradeId, String eventId, String diagnostic) {
        update(tradeId, eventId, truncate(diagnostic), false);
    }

    private void update(String tradeId, String eventId, String diagnostic, boolean published) {
        for (int attempt = 0; attempt < MAX_CAS_ATTEMPTS; attempt++) {
            Trade trade = trades.findById(tradeId);
            if (trade == null || trade.getOutbox() == null) return;
            Trade.OutboxIntent intent = trade.getOutbox().stream()
                    .filter(candidate -> eventId.equals(candidate.getEventId())).findFirst().orElse(null);
            if (intent == null || intent.getStatus() == Trade.OutboxIntent.Status.PUBLISHED) return;
            intent.setAttemptCount(intent.getAttemptCount() + 1);
            if (published) {
                intent.setStatus(Trade.OutboxIntent.Status.PUBLISHED);
                intent.setPublishedAt(Instant.now());
                intent.setLastDiagnostic(null);
            } else {
                intent.setStatus(Trade.OutboxIntent.Status.PENDING);
                intent.setLastDiagnostic(diagnostic);
            }
            trade.setUpdatedAt(Instant.now());
            try {
                trades.save(trade);
                return;
            } catch (RestClientResponseException conflict) {
                if (conflict.getStatusCode().value() != 409) throw conflict;
                // Re-read the latest _rev and revalidate the intent before another bounded CAS attempt.
            }
        }
        throw new TransientIngestionException("Outbox state update encountered repeated CouchDB revision conflicts.");
    }

    private static String truncate(String value) {
        if (value == null) return "Publication failed.";
        return value.length() <= 500 ? value : value.substring(0, 500);
    }
}
