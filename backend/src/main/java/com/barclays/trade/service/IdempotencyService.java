package com.barclays.trade.service;

import com.barclays.trade.model.IdempotencyRecord;
import com.barclays.trade.repository.IdempotencyRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClientResponseException;

import java.time.Duration;
import java.time.Instant;

/**
 * CouchDB-backed lease and fencing-token service. A token fences this claim record only;
 * handlers must separately check the token/state when coordinating writes to business documents.
 */
@Service
public class IdempotencyService {
    private static final int MAX_CAS_ATTEMPTS = 8;
    private static final String DATABASE_ID_PREFIX = "idem::";

    @org.springframework.beans.factory.annotation.Autowired
    private TradeProcessingMetrics processingMetrics;
    private final IdempotencyRepository repository;
    private final Duration leaseDuration;

    public IdempotencyService(IdempotencyRepository repository,
                              @Value("${app.idempotency.lease-duration:60s}") Duration leaseDuration) {
        if (leaseDuration.isZero() || leaseDuration.isNegative()) {
            throw new IllegalArgumentException("Idempotency lease duration must be positive.");
        }
        this.repository = repository;
        this.leaseDuration = leaseDuration;
    }

    public ClaimResult claim(String messageId, String stage, String payloadHash, String ownerId) {
        return claim(messageId, stage, payloadHash, ownerId, Instant.now());
    }

    /** Intake time is stored in the existing durable receipt; reclaiming never resets it. */
    public ClaimResult claim(String messageId, String stage, String payloadHash, String ownerId, Instant firstConsumed) {
        java.util.Objects.requireNonNull(firstConsumed, "firstConsumed");
        requireText(messageId, "messageId");
        requireText(stage, "stage");
        requireText(payloadHash, "payloadHash");
        requireText(ownerId, "ownerId");
        String id = documentId(messageId, stage);

        for (int attempt = 0; attempt < MAX_CAS_ATTEMPTS; attempt++) {
            Instant now = Instant.now();
            IdempotencyRecord record = repository.findById(id);
            if (record == null) {
                record = newRecord(id, messageId, stage, payloadHash, ownerId, now);
                record.setCreatedAt(firstConsumed);
                try {
                    repository.save(record);
                    return acquired(record);
                } catch (RestClientResponseException conflict) {
                    if (conflict.getStatusCode().value() != 409) throw conflict;
                    continue; // A concurrent create won; re-read and reconcile its document.
                }
            }

            if (!payloadHash.equals(record.getPayloadHash())) {
                return result(Outcome.PAYLOAD_CONFLICT, record, null);
            }
            if (record.getStatus() == IdempotencyRecord.Status.COMPLETED) {
                return result(Outcome.ALREADY_COMPLETED, record, null);
            }
            if (record.getStatus() == IdempotencyRecord.Status.IN_PROGRESS
                    && record.getLeaseExpiresAt() != null && record.getLeaseExpiresAt().isAfter(now)) {
                return result(Outcome.IN_PROGRESS, record, null);
            }

            // FAILED or expired IN_PROGRESS: claim by updating the latest _rev.
            record.setStatus(IdempotencyRecord.Status.IN_PROGRESS);
            record.setOwnerId(ownerId);
            record.setLeaseExpiresAt(now.plus(leaseDuration));
            record.setFencingToken(record.getFencingToken() + 1);
            record.setAttemptCount(record.getAttemptCount() + 1);
            record.setUpdatedAt(now);
            record.setCompletedAt(null);
            record.setDiagnostic(null);
            try {
                repository.save(record);
                return acquired(record);
            } catch (RestClientResponseException conflict) {
                if (conflict.getStatusCode().value() != 409) throw conflict;
                // A competing revision won; re-read and re-check payload, status and lease.
            }
        }
        return new ClaimResult(Outcome.RETRYABLE_CONTENTION, null, null, null);
    }

    public TransitionResult complete(Claim claim) {
        return transition(claim, IdempotencyRecord.Status.COMPLETED, null);
    }

    /** Extends a live lease only for its current owner/token; an expired lease cannot be revived. */
    public TransitionResult renew(Claim claim) {
        if (claim == null) throw new IllegalArgumentException("Claim is required.");
        for (int attempt = 0; attempt < MAX_CAS_ATTEMPTS; attempt++) {
            IdempotencyRecord record = repository.findById(claim.documentId());
            if (record == null) return new TransitionResult(TransitionOutcome.NOT_FOUND, null);
            Instant now = Instant.now();
            if (!ownsLiveLease(record, claim, now)) {
                return new TransitionResult(TransitionOutcome.STALE_CLAIM, snapshot(record));
            }
            record.setLeaseExpiresAt(now.plus(leaseDuration));
            record.setUpdatedAt(now);
            try {
                repository.save(record);
                return new TransitionResult(TransitionOutcome.RENEWED, snapshot(record));
            } catch (RestClientResponseException conflict) {
                if (conflict.getStatusCode().value() != 409) throw conflict;
                // Re-read and revalidate ownership before considering another renewal attempt.
            }
        }
        return new TransitionResult(TransitionOutcome.RETRYABLE_CONTENTION, null);
    }

    public TransitionResult fail(Claim claim, String diagnostic) {
        requireText(diagnostic, "diagnostic");
        return transition(claim, IdempotencyRecord.Status.FAILED, diagnostic);
    }

    public StatusSnapshot getStatus(String messageId, String stage) {
        requireText(messageId, "messageId");
        requireText(stage, "stage");
        IdempotencyRecord record = repository.findById(documentId(messageId, stage));
        return record == null ? null : snapshot(record);
    }

    public static String documentId(String messageId, String stage) {
        requireText(messageId, "messageId");
        requireText(stage, "stage");
        return DATABASE_ID_PREFIX + stage + "::" + messageId;
    }

    private TransitionResult transition(Claim claim, IdempotencyRecord.Status target, String diagnostic) {
        if (claim == null) throw new IllegalArgumentException("Claim is required.");
        for (int attempt = 0; attempt < MAX_CAS_ATTEMPTS; attempt++) {
            IdempotencyRecord record = attempt == 0 && claim.revision() != null
                    && claim.leaseExpiresAt() != null && claim.leaseExpiresAt().isAfter(Instant.now())
                    ? acquiredRecord(claim) : repository.findById(claim.documentId());
            if (record == null) return new TransitionResult(TransitionOutcome.NOT_FOUND, null);
            Instant now = Instant.now();
            if (!ownsLiveLease(record, claim, now)) {
                return new TransitionResult(TransitionOutcome.STALE_CLAIM, snapshot(record));
            }
            record.setStatus(target);
            record.setLeaseExpiresAt(null);
            record.setUpdatedAt(now);
            record.setDiagnostic(diagnostic);
            record.setCompletedAt(target == IdempotencyRecord.Status.COMPLETED ? now : null);
            try {
                repository.save(record);
                return new TransitionResult(target == IdempotencyRecord.Status.COMPLETED
                        ? TransitionOutcome.COMPLETED : TransitionOutcome.FAILED, snapshot(record));
            } catch (RestClientResponseException conflict) {
                if (conflict.getStatusCode().value() != 409) throw conflict;
                // Re-read and re-check owner/token/lease before a bounded transition retry.
            }
        }
        return new TransitionResult(TransitionOutcome.RETRYABLE_CONTENTION, null);
    }

    /** A successful conditional write validates this exact revision; 409 falls back to owner/fence revalidation. */
    private static IdempotencyRecord acquiredRecord(Claim claim) {
        IdempotencyRecord record = new IdempotencyRecord();
        record.setId(claim.documentId()); record.setRev(claim.revision());
        record.setMessageId(claim.messageId()); record.setStage(claim.stage()); record.setOwnerId(claim.ownerId());
        record.setFencingToken(claim.fencingToken()); record.setPayloadHash(claim.payloadHash());
        record.setCreatedAt(claim.createdAt()); record.setLeaseExpiresAt(claim.leaseExpiresAt());
        record.setAttemptCount(claim.attemptCount()); record.setStatus(IdempotencyRecord.Status.IN_PROGRESS);
        return record;
    }

    private IdempotencyRecord newRecord(String id, String messageId, String stage, String hash,
                                        String ownerId, Instant now) {
        IdempotencyRecord record = new IdempotencyRecord();
        record.setId(id);
        record.setMessageId(messageId);
        record.setStage(stage);
        record.setPayloadHash(hash);
        record.setStatus(IdempotencyRecord.Status.IN_PROGRESS);
        record.setOwnerId(ownerId);
        record.setLeaseExpiresAt(now.plus(leaseDuration));
        record.setFencingToken(1);
        record.setAttemptCount(1);
        record.setCreatedAt(now);
        record.setUpdatedAt(now);
        return record;
    }

    private ClaimResult acquired(IdempotencyRecord record) {
        if (processingMetrics != null) processingMetrics.firstClaim(record);
        return result(Outcome.ACQUIRED, record,
                new Claim(record.getId(), record.getMessageId(), record.getStage(), record.getOwnerId(),
                        record.getFencingToken(), record.getPayloadHash(), record.getRev(), record.getCreatedAt(),
                        record.getLeaseExpiresAt(), record.getAttemptCount()));
    }

    private static ClaimResult result(Outcome outcome, IdempotencyRecord record, Claim claim) {
        return new ClaimResult(outcome, claim, record.getLeaseExpiresAt(), snapshot(record));
    }

    private static StatusSnapshot snapshot(IdempotencyRecord record) {
        return new StatusSnapshot(record.getId(), record.getMessageId(), record.getStage(), record.getStatus(),
                record.getOwnerId(), record.getLeaseExpiresAt(), record.getFencingToken(),
                record.getAttemptCount(), record.getPayloadHash(), record.getUpdatedAt(), record.getDiagnostic());
    }

    private static boolean ownsLiveLease(IdempotencyRecord record, Claim claim, Instant now) {
        return record.getStatus() == IdempotencyRecord.Status.IN_PROGRESS
                && claim.ownerId().equals(record.getOwnerId())
                && claim.fencingToken() == record.getFencingToken()
                && claim.payloadHash().equals(record.getPayloadHash())
                && record.getLeaseExpiresAt() != null && record.getLeaseExpiresAt().isAfter(now);
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException(name + " is required.");
    }

    public enum Outcome { ACQUIRED, ALREADY_COMPLETED, IN_PROGRESS, PAYLOAD_CONFLICT, RETRYABLE_CONTENTION }
    public enum TransitionOutcome { RENEWED, COMPLETED, FAILED, STALE_CLAIM, NOT_FOUND, RETRYABLE_CONTENTION }
    public record Claim(String documentId, String messageId, String stage, String ownerId,
                        long fencingToken, String payloadHash, String revision, Instant createdAt,
                        Instant leaseExpiresAt, long attemptCount) {
        public Claim(String documentId, String messageId, String stage, String ownerId, long fencingToken, String payloadHash) {
            this(documentId, messageId, stage, ownerId, fencingToken, payloadHash, null, null, null, 0);
        }
    }
    public record ClaimResult(Outcome outcome, Claim claim, Instant leaseExpiresAt, StatusSnapshot status) {}
    public record TransitionResult(TransitionOutcome outcome, StatusSnapshot status) {}
    public record StatusSnapshot(String documentId, String messageId, String stage,
                                 IdempotencyRecord.Status state, String ownerId, Instant leaseExpiresAt,
                                 long fencingToken, long attemptCount, String payloadHash,
                                 Instant updatedAt, String diagnostic) {}
}
