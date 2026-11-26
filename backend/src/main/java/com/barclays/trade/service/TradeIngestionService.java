package com.barclays.trade.service;

import com.barclays.trade.enums.TradeStatus;
import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.TradeRepository;
import org.springframework.beans.factory.annotation.Autowired;
import com.capstone.events.EventType;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClientResponseException;

import java.time.Instant;
import java.util.List;
import java.util.ArrayList;
import java.util.Objects;
import java.util.function.BooleanSupplier;

/** Ingestion-only persistence boundary for future Kafka intake. */
@Service
public class TradeIngestionService {
    private final TradeRepository tradeRepository;
    private final TradeMessageMapper mapper;
    private final ConfirmationService confirmations;

    @Autowired
    public TradeIngestionService(TradeRepository tradeRepository, TradeMessageMapper mapper,
                                 ConfirmationService confirmations) {
        this.tradeRepository = tradeRepository;
        this.mapper = mapper;
        this.confirmations = confirmations;
    }

    /** Test/legacy constructor for NEW-only paths that do not reconcile cancellation side effects. */
    public TradeIngestionService(TradeRepository tradeRepository, TradeMessageMapper mapper) {
        this(tradeRepository, mapper, null);
    }

    public IngestionResult ingest(com.capstone.events.model.TradeMessage message) {
        final TradeMessageMapper.TradeIngestionCommand command;
        try {
            command = mapper.toIngestionCommand(message);
        } catch (IllegalArgumentException invalid) {
            return IngestionResult.rejected(invalid.getMessage());
        }
        if (command.eventType() != EventType.NEW_TRADE) {
            return IngestionResult.rejected("REST ingestion accepts NEW_TRADE only.");
        }

        String tradeId = command.trade().tradeId();
        if (tradeRepository.findAll().stream().anyMatch(row -> tradeId.equals(row.get("tradeId")))) {
            return IngestionResult.conflict("Trade ID already exists.");
        }

        Trade document = new Trade();
        document.setId(tradeId);
        document.setTradeId(tradeId);
        document.setMessageId(command.messageId());
        document.setCorrelationId(command.correlationId());
        document.setSchemaVersion(command.schemaVersion());
        document.setSourceSystemTradeId(command.trade().sourceSystemTradeId());
        document.setProductType(command.trade().productType());
        document.setContractTradeDetails(command.trade());
        document.setTradeDetails(mapper.toLegacyPayload(command.trade()));
        document.setStatus(TradeStatus.RECEIVED);
        document.setReceivedAt(Instant.now());
        document.setUpdatedAt(document.getReceivedAt());
        try {
            tradeRepository.save(document);
        } catch (RestClientResponseException conflict) {
            if (conflict.getStatusCode().value() == 409) {
                return IngestionResult.conflict("Trade ID already exists.");
            }
            throw conflict;
        }
        return IngestionResult.accepted(tradeId);
    }

    /** Kafka lifecycle path. NEW creates, AMEND advances by one version, and CANCEL closes at the last version. */
    public IngestionResult ingestKafka(com.capstone.events.model.TradeMessage message, String payloadHash,
                                       long fencingToken, Trade.OutboxIntent outboxIntent,
                                       BooleanSupplier claimIsCurrent) {
        final TradeMessageMapper.TradeIngestionCommand command;
        try {
            command = mapper.toIngestionCommand(message);
        } catch (IllegalArgumentException invalid) {
            return IngestionResult.rejected(invalid.getMessage());
        }
        EventType eventType = command.eventType();
        if (payloadHash == null || payloadHash.isBlank() || claimIsCurrent == null
                || (eventType != EventType.CANCEL && outboxIntent == null)
                || (eventType == EventType.CANCEL && outboxIntent != null)) {
            return IngestionResult.rejected("Kafka ingestion metadata is required.");
        }
        String tradeId = command.trade().tradeId();
        for (int attempt = 0; attempt < 8; attempt++) {
            assertCurrent(claimIsCurrent);
            Trade current = tradeRepository.findById(tradeId);
            if (current != null) {
                IngestionResult duplicate = reconcileLifecycle(current, command, payloadHash, outboxIntent, claimIsCurrent);
                if (duplicate != null) return duplicate;
            }

            Trade updated;
            if (eventType == EventType.NEW_TRADE) {
                if (current != null) return IngestionResult.conflict("Trade ID already exists.");
                updated = newTrade(command);
                updated.setIngestionPayloadHash(payloadHash);
                updated.setIngestionFencingToken(fencingToken);
                updated.setOutbox(List.of(outboxIntent));
                updated.setLifecycleEvents(List.of(lifecycleEvent(command, payloadHash)));
            } else {
                if (current == null) return IngestionResult.conflict(eventType + " requires an existing trade.");
                if (cancellationPending(current)) {
                    return IngestionResult.retry("An earlier cancellation must finish before another lifecycle event.");
                }
                if (current.getStatus() == TradeStatus.CANCELLED) {
                    return IngestionResult.conflict("Cancelled trades cannot be amended or cancelled again with a new message.");
                }
                var canonical = current.canonicalTerms();
                if (canonical.source() != Trade.TradeTermsSource.CONTRACT || canonical.contractTerms() == null) {
                    return IngestionResult.conflict("Kafka lifecycle events require an existing Kafka-originated trade.");
                }
                int currentVersion = canonical.contractTerms().version();
                if (eventType == EventType.AMEND && command.trade().version() != currentVersion + 1) {
                    return IngestionResult.conflict("AMEND version must be exactly one greater than the current trade version.");
                }
                if (eventType == EventType.CANCEL && command.trade().version() != currentVersion) {
                    return IngestionResult.conflict("CANCEL must carry the current trade version.");
                }
                updated = current;
                List<Trade.LifecycleEvent> events = updated.getLifecycleEvents() == null
                        ? new ArrayList<>() : new ArrayList<>(updated.getLifecycleEvents());
                if (eventType == EventType.AMEND) {
                    Trade.TradeHistoryEntry snapshot = new Trade.TradeHistoryEntry();
                    snapshot.setContractTradeDetails(canonical.contractTerms());
                    snapshot.setStatus(current.getStatus());
                    snapshot.setMessageId(current.getMessageId());
                    snapshot.setRecordedAt(Instant.now());
                    List<Trade.TradeHistoryEntry> history = current.getTradeHistory() == null
                            ? new ArrayList<>() : new ArrayList<>(current.getTradeHistory());
                    history.add(snapshot);
                    updated.setTradeHistory(history);
                    updated.setCanonicalContractTradeDetails(command.trade());
                    updated.setTradeDetails(mapper.toLegacyPayload(command.trade()));
                    updated.setSourceSystemTradeId(command.trade().sourceSystemTradeId());
                    updated.setProductType(command.trade().productType());
                    updated.setStatus(TradeStatus.RECEIVED);
                    // Clear only current-version stage markers. Historical confirmation and exception documents remain intact.
                    updated.setEnrichmentNotes(null);
                    updated.setEnrichmentPayloadHash(null); updated.setEnrichmentFencingToken(null);
                    updated.setStpValidationApproved(null); updated.setStpValidationReasons(null);
                    updated.setStpValidationPayloadHash(null); updated.setStpValidationFencingToken(null);
                    updated.setConfirmationId(null); updated.setConfirmationPayloadHash(null); updated.setConfirmationFencingToken(null);
                    updated.setExceptionId(null); updated.setExceptionPayloadHash(null); updated.setExceptionFencingToken(null);
                    List<Trade.OutboxIntent> intents = updated.getOutbox() == null
                            ? new ArrayList<>() : new ArrayList<>(updated.getOutbox());
                    intents.add(outboxIntent);
                    updated.setOutbox(intents);
                }
                // CANCEL retains its previous status until finishCancellation completes its durable receipt.
                events.add(lifecycleEvent(command, payloadHash));
                updated.setLifecycleEvents(events);
                updated.setMessageId(command.messageId());
                updated.setCorrelationId(command.correlationId());
                updated.setSchemaVersion(command.schemaVersion());
                updated.setIngestionPayloadHash(payloadHash);
                updated.setIngestionFencingToken(fencingToken);
                updated.setUpdatedAt(Instant.now());
            }

            assertCurrent(claimIsCurrent);
            try {
                tradeRepository.save(updated);
                if (eventType == EventType.CANCEL) finishCancellation(tradeId, command.messageId(), payloadHash, claimIsCurrent);
                return IngestionResult.accepted(tradeId);
            } catch (RestClientResponseException conflict) {
                if (conflict.getStatusCode().value() != 409) throw conflict;
                // Re-read current _rev and re-check duplicate identity/version before another CAS attempt.
            }
        }
        return IngestionResult.retry("Repeated CouchDB revision conflicts while applying trade lifecycle event.");
    }

    private Trade newTrade(TradeMessageMapper.TradeIngestionCommand command) {
        Trade document = new Trade();
        String tradeId = command.trade().tradeId();
        document.setId(tradeId);
        document.setTradeId(tradeId);
        document.setMessageId(command.messageId());
        document.setCorrelationId(command.correlationId());
        document.setSchemaVersion(command.schemaVersion());
        document.setSourceSystemTradeId(command.trade().sourceSystemTradeId());
        document.setProductType(command.trade().productType());
        document.setCanonicalContractTradeDetails(command.trade());
        document.setTradeDetails(mapper.toLegacyPayload(command.trade()));
        document.setStatus(TradeStatus.RECEIVED);
        document.setReceivedAt(Instant.now());
        document.setUpdatedAt(document.getReceivedAt());
        return document;
    }

    private IngestionResult reconcileLifecycle(Trade existing, TradeMessageMapper.TradeIngestionCommand command,
                                               String payloadHash, Trade.OutboxIntent intent,
                                               BooleanSupplier claimIsCurrent) {
        if (existing.getLifecycleEvents() != null) {
            Trade.LifecycleEvent received = existing.getLifecycleEvents().stream()
                    .filter(item -> command.messageId().equals(item.getMessageId())).findFirst().orElse(null);
            if (received != null) {
                if (!Objects.equals(received.getPayloadHash(), payloadHash)
                        || !Objects.equals(received.getEventType(), command.eventType().name())
                        || !Objects.equals(received.getTradeVersion(), command.trade().version())) {
                    return IngestionResult.conflict("Same message ID was already applied with different lifecycle content.");
                }
                boolean intentPresent = intent == null || (existing.getOutbox() != null && existing.getOutbox().stream()
                        .anyMatch(saved -> intent.getEventId().equals(saved.getEventId()) && sameIntent(saved, intent)));
                if (!intentPresent) return IngestionResult.retry("Lifecycle event exists but its deterministic output intent is missing.");
                if (command.eventType() == EventType.CANCEL && !Boolean.TRUE.equals(received.getCompleted())) {
                    finishCancellation(existing.getTradeId(), command.messageId(), payloadHash, claimIsCurrent);
                }
                return IngestionResult.recovered(existing.getTradeId());
            }
        }
        // Documents written before lifecycle receipts were introduced still carry the original NEW receipt fields.
        // Reconcile only the exact same hash and deterministic intent; never infer an AMEND/CANCEL from this fallback.
        if (command.eventType() == EventType.NEW_TRADE
                && Objects.equals(existing.getMessageId(), command.messageId())
                && Objects.equals(existing.getIngestionPayloadHash(), payloadHash)) {
            boolean sameIntent = intent != null && existing.getOutbox() != null && existing.getOutbox().stream()
                    .anyMatch(saved -> intent.getEventId().equals(saved.getEventId()) && sameIntent(saved, intent));
            if (sameIntent) return IngestionResult.recovered(existing.getTradeId());
        }
        // Different transport message IDs can represent the same already-applied business version.
        // Compare persisted exact terms; never infer identity from matching economics alone.
        if (sameBusinessEvent(existing, command)) return IngestionResult.recovered(existing.getTradeId());
        return null;
    }

    private static boolean sameBusinessEvent(Trade existing, TradeMessageMapper.TradeIngestionCommand command) {
        if (cancellationPending(existing)) return false;
        var terms = existing.canonicalTerms().contractTerms();
        if (terms == null) return false; // Never merge a legacy REST document by a lossy projection.
        if (command.eventType() == EventType.CANCEL) {
            return existing.getStatus() == TradeStatus.CANCELLED
                    && TradeMessageMapper.sameContractTerms(terms, command.trade());
        }
        boolean alreadyApplied = existing.getLifecycleEvents() != null && existing.getLifecycleEvents().stream()
                .anyMatch(event -> command.eventType().name().equals(event.getEventType())
                        && Objects.equals(command.trade().version(), event.getTradeVersion())
                        && Boolean.TRUE.equals(event.getCompleted()));
        // Pre-lifecycle documents can safely reconcile an identical original NEW_TRADE.
        boolean originalReceipt = command.eventType() == EventType.NEW_TRADE && Integer.valueOf(1).equals(terms.version())
                && existing.getIngestionPayloadHash() != null && existing.getOutbox() != null
                && existing.getOutbox().stream().anyMatch(intent -> "trade.accepted".equals(intent.getTopic())
                && existing.getTradeId().equals(intent.getKey()));
        if (!alreadyApplied && !originalReceipt) return false;
        if (TradeMessageMapper.sameContractTerms(terms, command.trade())) return true;
        return existing.getTradeHistory() != null && existing.getTradeHistory().stream()
                .anyMatch(snapshot -> TradeMessageMapper.sameContractTerms(snapshot.getContractTradeDetails(), command.trade()));
    }

    private static Trade.LifecycleEvent lifecycleEvent(TradeMessageMapper.TradeIngestionCommand command, String hash) {
        Trade.LifecycleEvent event = new Trade.LifecycleEvent();
        event.setMessageId(command.messageId());
        event.setEventType(command.eventType().name());
        event.setTradeVersion(command.trade().version());
        event.setPayloadHash(hash);
        event.setReceivedAt(Instant.now());
        event.setCompleted(command.eventType() != EventType.CANCEL);
        return event;
    }

    static boolean cancellationPending(Trade trade) {
        return trade.getLifecycleEvents() != null && trade.getLifecycleEvents().stream()
                .anyMatch(event -> EventType.CANCEL.name().equals(event.getEventType())
                        && !Boolean.TRUE.equals(event.getCompleted()));
    }

    private void finishCancellation(String tradeId, String messageId, String payloadHash,
                                    BooleanSupplier claimIsCurrent) {
        if (confirmations == null) throw new TransientIngestionException(
                "Confirmation lifecycle service is required to complete cancellation.", com.capstone.events.Stages.INGESTION);
        assertCurrent(claimIsCurrent);
        confirmations.cancelGeneratedForKafka(tradeId, claimIsCurrent);
        for (int attempt = 0; attempt < 8; attempt++) {
            assertCurrent(claimIsCurrent);
            Trade current = tradeRepository.findById(tradeId);
            if (current == null || !Objects.equals(current.getMessageId(), messageId)) {
                throw new TransientIngestionException("Cancelled trade changed before confirmation invalidation completed.",
                        com.capstone.events.Stages.INGESTION);
            }
            Trade.LifecycleEvent event = current.getLifecycleEvents() == null ? null : current.getLifecycleEvents().stream()
                    .filter(item -> messageId.equals(item.getMessageId())).findFirst().orElse(null);
            if (event == null || !Objects.equals(event.getPayloadHash(), payloadHash)
                    || !EventType.CANCEL.name().equals(event.getEventType())) {
                throw new TransientIngestionException("Cancellation lifecycle receipt is unavailable for recovery.",
                        com.capstone.events.Stages.INGESTION);
            }
            if (Boolean.TRUE.equals(event.getCompleted())) return;
            event.setCompleted(true);
            current.setStatus(TradeStatus.CANCELLED);
            current.setUpdatedAt(Instant.now());
            try { tradeRepository.save(current); return; }
            catch (RestClientResponseException conflict) {
                if (conflict.getStatusCode().value() != 409) throw conflict;
                // Re-read the latest revision and repeat the deterministic confirmation cancellation.
            }
        }
        throw new TransientIngestionException("Repeated CouchDB conflicts while finalizing cancellation.",
                com.capstone.events.Stages.INGESTION);
    }

    private static boolean sameIntent(Trade.OutboxIntent left, Trade.OutboxIntent right) {
        return Objects.equals(left.getTopic(), right.getTopic()) && Objects.equals(left.getKey(), right.getKey())
                && Objects.equals(left.getPayload(), right.getPayload()) && Objects.equals(left.getHeaders(), right.getHeaders());
    }

    private static void assertCurrent(BooleanSupplier claimIsCurrent) {
        if (!claimIsCurrent.getAsBoolean()) throw new StaleIngestionClaimException();
    }

    public static class StaleIngestionClaimException extends RuntimeException {
        public StaleIngestionClaimException() { super("Idempotency claim is no longer current."); }
    }

    public record IngestionResult(Outcome outcome, String tradeId, String message) {
        public enum Outcome { ACCEPTED, RECOVERED, CONFLICT, REJECTED, RETRY }
        static IngestionResult accepted(String id) { return new IngestionResult(Outcome.ACCEPTED, id, "Trade ingested."); }
        static IngestionResult recovered(String id) { return new IngestionResult(Outcome.RECOVERED, id, "Existing ingestion and outbox recovered."); }
        static IngestionResult retry(String message) { return new IngestionResult(Outcome.RETRY, null, message); }
        static IngestionResult conflict(String message) { return new IngestionResult(Outcome.CONFLICT, null, message); }
        static IngestionResult rejected(String message) { return new IngestionResult(Outcome.REJECTED, null, message); }
    }
}
