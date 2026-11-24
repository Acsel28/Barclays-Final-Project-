package com.barclays.trade.service;

import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.TradeRepository;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClientResponseException;

import java.time.Instant;

/** Revision-safe mutations of outbox intents embedded in authoritative trade documents. */
@Service
public class TradeOutboxService {
    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(TradeOutboxService.class);
    private static final int MAX_CAS_ATTEMPTS = 8;
    private final TradeRepository trades;

    public TradeOutboxService(TradeRepository trades) { this.trades = trades; }

    public void markPublished(String tradeId, String eventId) { update(tradeId, eventId, null, true); }
    public void recordFailure(String tradeId, String eventId, String diagnostic) {
        update(tradeId, eventId, truncate(diagnostic), false);
    }

    public record Publication(String tradeId, String eventId, Instant confirmedAt) {
        Publication(String tradeId, String eventId) { this(tradeId, eventId, null); }
    }
    public record PublicationBatch(java.util.List<Publication> published, boolean complete) {}

    /** Amortize HTTP/commit overhead while retaining each document's revision and retrying only conflicts. */
    public PublicationBatch markPublishedBatch(java.util.Map<String, java.util.List<Trade.OutboxIntent>> acknowledged) {
        if (acknowledged.isEmpty()) return new PublicationBatch(java.util.List.of(), true);
        var documents = trades.findByIds(java.util.List.copyOf(acknowledged.keySet()));
        var changed = new java.util.ArrayList<Trade>();
        var updates = new java.util.HashMap<String, java.util.List<Publication>>();
        boolean complete = documents.size() == acknowledged.size();
        if (!complete) log.warn("Outbox publication batch has missing trade documents; retaining checkpoint.");
        for (Trade trade : documents) {
            var targets = acknowledged.get(trade.getTradeId());
            if (targets == null) throw new IllegalStateException("Unexpected trade in outbox batch.");
            var publications = new java.util.ArrayList<Publication>();
            for (var sent : targets) {
                var stored = trade.getOutbox() == null ? null : trade.getOutbox().stream()
                        .filter(intent -> sent.getEventId().equals(intent.getEventId())).findFirst().orElse(null);
                if (stored == null) {
                    complete = false;
                    log.warn("Outbox intent missing before publication marking eventId={}", sent.getEventId());
                    continue;
                }
                if (!java.util.Objects.equals(sent.getTopic(), stored.getTopic())
                        || !java.util.Objects.equals(sent.getKey(), stored.getKey())
                        || !java.util.Objects.equals(sent.getPayload(), stored.getPayload())
                        || !java.util.Objects.equals(sent.getHeaders(), stored.getHeaders())) {
                    throw new IllegalStateException("Acknowledged outbox content changed before publication marking.");
                }
                if (stored.getStatus() == Trade.OutboxIntent.Status.PUBLISHED) continue;
                stored.setStatus(Trade.OutboxIntent.Status.PUBLISHED);
                stored.setAttemptCount(stored.getAttemptCount() + 1);
                stored.setPublishedAt(Instant.now()); stored.setLastDiagnostic(null);
                publications.add(new Publication(trade.getTradeId(), stored.getEventId()));
            }
            if (!publications.isEmpty()) {
                trade.setUpdatedAt(Instant.now()); changed.add(trade); updates.put(trade.getId(), publications);
            }
        }
        if (changed.isEmpty()) return new PublicationBatch(java.util.List.of(), complete);
        var published = new java.util.ArrayList<Publication>();
        var results = trades.saveBatch(changed);
        Instant bulkConfirmedAt = Instant.now();
        for (var result : results) {
            if (result.error() == null) for (var publication : updates.get(result.id())) {
                published.add(new Publication(publication.tradeId(), publication.eventId(), bulkConfirmedAt));
            }
            else if ("conflict".equals(result.error())) {
                for (Publication publication : updates.get(result.id())) {
                    try {
                        if (update(publication.tradeId(), publication.eventId(), null, true)) {
                            published.add(new Publication(publication.tradeId(), publication.eventId(), Instant.now()));
                        }
                    } catch (RuntimeException retryFailed) {
                        complete = false; publicationFailure(publication, retryFailed.toString());
                    }
                }
            } else {
                complete = false;
                for (var publication : updates.get(result.id())) publicationFailure(publication, result.error());
            } // Keep the checkpoint: other rows may already have committed.
        }
        return new PublicationBatch(java.util.List.copyOf(published), complete);
    }

    private void publicationFailure(Publication publication, String diagnostic) {
        log.warn("Outbox publication marking failed eventId={}: {}", publication.eventId(), diagnostic);
        try { recordFailure(publication.tradeId(), publication.eventId(), diagnostic); }
        catch (RuntimeException failure) { log.warn("Could not record outbox diagnostic: {}", failure.toString()); }
    }

    private boolean update(String tradeId, String eventId, String diagnostic, boolean published) {
        for (int attempt = 0; attempt < MAX_CAS_ATTEMPTS; attempt++) {
            Trade trade = trades.findById(tradeId);
            if (trade == null || trade.getOutbox() == null) {
                if (published) throw new TransientIngestionException("Trade outbox disappeared before publication marking.");
                return false;
            }
            Trade.OutboxIntent intent = trade.getOutbox().stream()
                    .filter(candidate -> eventId.equals(candidate.getEventId())).findFirst().orElse(null);
            if (intent == null) {
                if (published) throw new TransientIngestionException("Outbox intent disappeared before publication marking.");
                return false;
            }
            if (intent.getStatus() == Trade.OutboxIntent.Status.PUBLISHED) return false;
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
                return true;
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
