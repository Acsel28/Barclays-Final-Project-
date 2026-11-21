package com.barclays.trade.service;

import com.barclays.trade.model.IdempotencyRecord;
import com.barclays.trade.repository.IdempotencyRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.web.client.HttpClientErrorException;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class IdempotencyServiceTests {
    private FakeRepository repository;
    private IdempotencyService service;

    @BeforeEach
    void setUp() {
        repository = new FakeRepository();
        service = new IdempotencyService(repository, Duration.ofSeconds(60));
    }

    @Test
    void firstConsumptionTimestampSurvivesReclaim() {
        Instant first = Instant.now().minusSeconds(5);
        var acquired = service.claim("MSG-TIMING", "INGESTION", "hash", "worker-a", first);
        service.fail(acquired.claim(), "transient");
        service.claim("MSG-TIMING", "INGESTION", "hash", "worker-b", Instant.now());
        assertThat(repository.findById("idem::INGESTION::MSG-TIMING").getCreatedAt()).isEqualTo(first);
    }

    @Test
    void firstClaimCreatesPersistentInProgressDocument() {
        var result = service.claim("MSG-1", "INGESTION", "hash-a", "worker-a");
        assertThat(result.outcome()).isEqualTo(IdempotencyService.Outcome.ACQUIRED);
        assertThat(result.claim().fencingToken()).isEqualTo(1);
        assertThat(result.status().documentId()).isEqualTo("idem::INGESTION::MSG-1");
        assertThat(result.status().state()).isEqualTo(IdempotencyRecord.Status.IN_PROGRESS);
        assertThat(result.status().attemptCount()).isEqualTo(1);
        assertThat(result.status().leaseExpiresAt()).isAfter(Instant.now());
        assertThat(repository.documents).containsKey("idem::INGESTION::MSG-1");
    }

    @Test
    void repeatedClaimDuringActiveLeaseReturnsInProgress() {
        service.claim("MSG-1", "INGESTION", "hash-a", "worker-a");
        var result = service.claim("MSG-1", "INGESTION", "hash-a", "worker-b");
        assertThat(result.outcome()).isEqualTo(IdempotencyService.Outcome.IN_PROGRESS);
        assertThat(result.status().ownerId()).isEqualTo("worker-a");
    }

    @Test
    void completedMessageIsReturnedAsCompletedDuplicate() {
        var claim = service.claim("MSG-1", "INGESTION", "hash-a", "worker-a").claim();
        assertThat(service.complete(claim).outcome()).isEqualTo(IdempotencyService.TransitionOutcome.COMPLETED);
        assertThat(service.claim("MSG-1", "INGESTION", "hash-a", "worker-b").outcome())
                .isEqualTo(IdempotencyService.Outcome.ALREADY_COMPLETED);
    }

    @Test
    void changedPayloadForSameIdentityIsPermanentConflict() {
        service.claim("MSG-1", "INGESTION", "hash-a", "worker-a");
        var result = service.claim("MSG-1", "INGESTION", "hash-b", "worker-b");
        assertThat(result.outcome()).isEqualTo(IdempotencyService.Outcome.PAYLOAD_CONFLICT);
    }

    @Test
    void expiredLeaseCanBeReclaimedAndIncrementsFencingAndAttemptCounters() {
        var original = service.claim("MSG-1", "INGESTION", "hash-a", "worker-a").claim();
        repository.expire(original.documentId());
        var reclaimed = service.claim("MSG-1", "INGESTION", "hash-a", "worker-b");
        assertThat(reclaimed.outcome()).isEqualTo(IdempotencyService.Outcome.ACQUIRED);
        assertThat(reclaimed.claim().fencingToken()).isEqualTo(original.fencingToken() + 1);
        assertThat(reclaimed.status().attemptCount()).isEqualTo(2);
        assertThat(reclaimed.status().ownerId()).isEqualTo("worker-b");
    }

    @Test
    void currentOwnerCanRenewLeaseWithoutChangingFenceOrAttempt() {
        var acquired = service.claim("MSG-1", "INGESTION", "hash-a", "worker-a");
        Instant originalExpiry = acquired.leaseExpiresAt();
        // Windows may return the same Instant for adjacent calls; renewal must occur on a later clock tick.
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(1))
                .until(() -> Instant.now().isAfter(originalExpiry.minusSeconds(60)));

        var renewed = service.renew(acquired.claim());

        assertThat(renewed.outcome()).isEqualTo(IdempotencyService.TransitionOutcome.RENEWED);
        assertThat(renewed.status().leaseExpiresAt()).isAfter(originalExpiry);
        assertThat(renewed.status().fencingToken()).isEqualTo(acquired.claim().fencingToken());
        assertThat(renewed.status().attemptCount()).isEqualTo(1);
    }

    @Test
    void expiredOwnerCannotRenewLeaseEvenBeforeAnotherClaimantReclaimsIt() {
        var claim = service.claim("MSG-1", "INGESTION", "hash-a", "worker-a").claim();
        repository.expire(claim.documentId());

        var result = service.renew(claim);

        assertThat(result.outcome()).isEqualTo(IdempotencyService.TransitionOutcome.STALE_CLAIM);
        assertThat(result.status().leaseExpiresAt()).isBefore(Instant.now());
    }

    @Test
    void renewal409RechecksOwnerAndDoesNotReportRenewalAfterTakeover() {
        var claim = service.claim("MSG-1", "INGESTION", "hash-a", "worker-a").claim();
        repository.updateConflictWinner = true;

        var result = service.renew(claim);

        assertThat(result.outcome()).isEqualTo(IdempotencyService.TransitionOutcome.STALE_CLAIM);
        assertThat(result.status().ownerId()).isEqualTo("winner");
        assertThat(result.status().fencingToken()).isGreaterThan(claim.fencingToken());
    }

    @Test
    void oldOwnerCannotCompleteOrFailAfterLeaseReclaim() {
        var oldClaim = service.claim("MSG-1", "INGESTION", "hash-a", "worker-a").claim();
        repository.expire(oldClaim.documentId());
        service.claim("MSG-1", "INGESTION", "hash-a", "worker-b");
        assertThat(service.complete(oldClaim).outcome()).isEqualTo(IdempotencyService.TransitionOutcome.STALE_CLAIM);
        assertThat(service.fail(oldClaim, "stale failure").outcome()).isEqualTo(IdempotencyService.TransitionOutcome.STALE_CLAIM);
        assertThat(service.getStatus("MSG-1", "INGESTION").state()).isEqualTo(IdempotencyRecord.Status.IN_PROGRESS);
    }

    @Test
    void currentOwnerCanCompleteOrFailClaim() {
        var completeClaim = service.claim("MSG-C", "CONFIRMATION", "hash-c", "worker-c").claim();
        assertThat(service.complete(completeClaim).outcome()).isEqualTo(IdempotencyService.TransitionOutcome.COMPLETED);
        var failClaim = service.claim("MSG-F", "ENRICHMENT", "hash-f", "worker-f").claim();
        var failed = service.fail(failClaim, "reference lookup unavailable");
        assertThat(failed.outcome()).isEqualTo(IdempotencyService.TransitionOutcome.FAILED);
        assertThat(failed.status().state()).isEqualTo(IdempotencyRecord.Status.FAILED);
        assertThat(failed.status().diagnostic()).isEqualTo("reference lookup unavailable");
    }

    @Test
    void stateSurvivesServiceReconstructionThroughRepository() {
        var claim = service.claim("MSG-1", "STP_VALIDATION", "hash-a", "worker-a").claim();
        var restartedService = new IdempotencyService(repository, Duration.ofSeconds(60));
        assertThat(restartedService.claim("MSG-1", "STP_VALIDATION", "hash-a", "worker-b").outcome())
                .isEqualTo(IdempotencyService.Outcome.IN_PROGRESS);
        assertThat(restartedService.complete(claim).outcome()).isEqualTo(IdempotencyService.TransitionOutcome.COMPLETED);
        assertThat(new IdempotencyService(repository, Duration.ofSeconds(60))
                .getStatus("MSG-1", "STP_VALIDATION").state()).isEqualTo(IdempotencyRecord.Status.COMPLETED);
    }

    @Test
    void create409IsRereadAndReconciledInsteadOfClaiming() {
        repository.createConflictWinner = true;
        var result = service.claim("MSG-1", "INGESTION", "hash-a", "loser");
        assertThat(result.outcome()).isEqualTo(IdempotencyService.Outcome.IN_PROGRESS);
        assertThat(result.status().ownerId()).isEqualTo("winner");
        assertThat(repository.readCount).isEqualTo(2);
    }

    @Test
    void update409IsRereadAndReconciledInsteadOfReturningStaleClaim() {
        var claim = service.claim("MSG-1", "INGESTION", "hash-a", "worker-a").claim();
        repository.expire(claim.documentId());
        repository.updateConflictWinner = true;
        var result = service.claim("MSG-1", "INGESTION", "hash-a", "loser");
        assertThat(result.outcome()).isEqualTo(IdempotencyService.Outcome.IN_PROGRESS);
        assertThat(result.status().ownerId()).isEqualTo("winner");
    }

    private static final class FakeRepository implements IdempotencyRepository {
        private final Map<String, IdempotencyRecord> documents = new HashMap<>();
        private long revision;
        private int readCount;
        private boolean createConflictWinner;
        private boolean updateConflictWinner;

        @Override
        public IdempotencyRecord findById(String id) {
            readCount++;
            return copy(documents.get(id));
        }

        @Override
        public IdempotencyRecord save(IdempotencyRecord record) {
            IdempotencyRecord current = documents.get(record.getId());
            if (current == null && createConflictWinner) {
                createConflictWinner = false;
                var winner = copy(record);
                winner.setOwnerId("winner");
                winner.setRev("rev-" + ++revision);
                documents.put(winner.getId(), winner);
                throw conflict409();
            }
            if (current != null && updateConflictWinner) {
                updateConflictWinner = false;
                var winner = copy(current);
                winner.setOwnerId("winner");
                winner.setLeaseExpiresAt(Instant.now().plusSeconds(60));
                winner.setFencingToken(winner.getFencingToken() + 1);
                winner.setAttemptCount(winner.getAttemptCount() + 1);
                winner.setRev("rev-" + ++revision);
                documents.put(winner.getId(), winner);
                throw conflict409();
            }
            if (current == null && record.getRev() != null) throw conflict409();
            if (current != null && !current.getRev().equals(record.getRev())) throw conflict409();
            var stored = copy(record);
            stored.setRev("rev-" + ++revision);
            documents.put(stored.getId(), stored);
            record.setRev(stored.getRev());
            return record;
        }

        private void expire(String id) {
            var record = copy(documents.get(id));
            record.setLeaseExpiresAt(Instant.now().minusSeconds(1));
            documents.put(id, record);
        }

        private static IdempotencyRecord copy(IdempotencyRecord source) {
            if (source == null) return null;
            var target = new IdempotencyRecord();
            target.setId(source.getId()); target.setRev(source.getRev());
            target.setMessageId(source.getMessageId()); target.setStage(source.getStage());
            target.setStatus(source.getStatus()); target.setOwnerId(source.getOwnerId());
            target.setLeaseExpiresAt(source.getLeaseExpiresAt()); target.setFencingToken(source.getFencingToken());
            target.setAttemptCount(source.getAttemptCount()); target.setPayloadHash(source.getPayloadHash());
            target.setCreatedAt(source.getCreatedAt()); target.setUpdatedAt(source.getUpdatedAt());
            target.setCompletedAt(source.getCompletedAt()); target.setDiagnostic(source.getDiagnostic());
            return target;
        }

        private static HttpClientErrorException conflict409() {
            return HttpClientErrorException.create(HttpStatus.CONFLICT, "Conflict", HttpHeaders.EMPTY,
                    new byte[0], null);
        }
    }
}
