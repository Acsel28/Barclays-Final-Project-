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

    @Test void completingUnchangedAcquiredRevisionDoesNotReadItAgain() {
        var acquired = service.claim("CAS-COMPLETE", "INGESTION", "hash", "worker");
        int reads = repository.readCount;
        assertThat(service.complete(acquired.claim()).outcome()).isEqualTo(IdempotencyService.TransitionOutcome.COMPLETED);
        assertThat(repository.readCount).isEqualTo(reads);
        assertThat(service.getStatus("CAS-COMPLETE", "INGESTION").attemptCount()).isEqualTo(1);
    }

    @Test void completionAfterHeartbeatRenewalRechecksLatestRevisionAndPreservesMetadata() {
        var acquired = service.claim("RENEW-COMPLETE", "INGESTION", "hash", "worker");
        assertThat(service.renew(acquired.claim()).outcome()).isEqualTo(IdempotencyService.TransitionOutcome.RENEWED);
        int reads = repository.readCount;
        assertThat(service.complete(acquired.claim()).outcome()).isEqualTo(IdempotencyService.TransitionOutcome.COMPLETED);
        assertThat(repository.readCount).isEqualTo(reads + 1);
        assertThat(repository.findById(acquired.claim().documentId()).getCreatedAt()).isNotNull();
    }

    @Test void completionRereadsRenewedLeaseWhenOriginalDeadlineHasPassed() {
        var acquired = service.claim("LONG-COMPLETE", "INGESTION", "hash", "worker");
        service.renew(acquired.claim());
        var old = acquired.claim();
        var expiredSnapshot = new IdempotencyService.Claim(old.documentId(), old.messageId(), old.stage(), old.ownerId(),
                old.fencingToken(), old.payloadHash(), old.revision(), old.createdAt(), Instant.now().minusSeconds(1), old.attemptCount());
        assertThat(service.complete(expiredSnapshot).outcome()).isEqualTo(IdempotencyService.TransitionOutcome.COMPLETED);
    }

    @Test void repositoryCoalescesConcurrentWritesAndReturnsTheirDurableRevisions() throws Exception {
        var couch = org.mockito.Mockito.mock(com.barclays.trade.repository.CouchDbRepository.class);
        org.mockito.Mockito.when(couch.saveBatch(org.mockito.ArgumentMatchers.eq("idempotency"), org.mockito.ArgumentMatchers.anyList()))
                .thenAnswer(call -> ((java.util.List<IdempotencyRecord>) call.getArgument(1)).stream().map(record ->
                        new com.barclays.trade.repository.CouchDbRepository.BulkResult(record.getId(), "2-durable", null)).toList());
        var batchRepository = new com.barclays.trade.repository.CouchDbIdempotencyRepository(couch, Duration.ofMillis(100));
        var first = new IdempotencyRecord(); first.setId("A"); var second = new IdempotencyRecord(); second.setId("B");
        try (var pool = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var gate = new java.util.concurrent.CountDownLatch(1);
            var a = pool.submit(() -> { gate.await(); return batchRepository.save(first); });
            var b = pool.submit(() -> { gate.await(); return batchRepository.save(second); });
            gate.countDown();
            assertThat(a.get(5, java.util.concurrent.TimeUnit.SECONDS).getRev()).isEqualTo("2-durable");
            assertThat(b.get(5, java.util.concurrent.TimeUnit.SECONDS).getRev()).isEqualTo("2-durable");
            org.mockito.Mockito.verify(couch).saveBatch(org.mockito.ArgumentMatchers.eq("idempotency"),
                    org.mockito.ArgumentMatchers.argThat(documents -> documents.size() == 2));
        } finally { batchRepository.stop(); }
    }

    @Test void repositoryReportsPartialConflictsToTheOriginalCaller() throws Exception {
        var couch = org.mockito.Mockito.mock(com.barclays.trade.repository.CouchDbRepository.class);
        org.mockito.Mockito.when(couch.saveBatch(org.mockito.ArgumentMatchers.eq("idempotency"), org.mockito.ArgumentMatchers.anyList()))
                .thenAnswer(call -> ((java.util.List<IdempotencyRecord>) call.getArgument(1)).stream().map(record ->
                        new com.barclays.trade.repository.CouchDbRepository.BulkResult(record.getId(),
                                "A".equals(record.getId()) ? "2-durable" : null, "A".equals(record.getId()) ? null : "conflict")).toList());
        var batchRepository = new com.barclays.trade.repository.CouchDbIdempotencyRepository(couch, Duration.ofMillis(100));
        var first = new IdempotencyRecord(); first.setId("A"); var second = new IdempotencyRecord(); second.setId("B");
        try (var pool = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var a = pool.submit(() -> batchRepository.save(first)); var b = pool.submit(() -> batchRepository.save(second));
            assertThat(a.get(5, java.util.concurrent.TimeUnit.SECONDS).getRev()).isEqualTo("2-durable");
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> b.get(5, java.util.concurrent.TimeUnit.SECONDS))
                    .hasCauseInstanceOf(org.springframework.web.client.HttpClientErrorException.class);
            assertThat(second.getRev()).isNull();
        } finally { batchRepository.stop(); }
    }

    @Test void repositoryPropagatesTransportFailuresAndCanDisableCoalescing() {
        var couch = org.mockito.Mockito.mock(com.barclays.trade.repository.CouchDbRepository.class);
        org.mockito.Mockito.when(couch.saveBatch(org.mockito.ArgumentMatchers.eq("idempotency"), org.mockito.ArgumentMatchers.anyList()))
                .thenThrow(new org.springframework.web.client.ResourceAccessException("unavailable"));
        var batchRepository = new com.barclays.trade.repository.CouchDbIdempotencyRepository(couch, Duration.ofMillis(1));
        var record = new IdempotencyRecord(); record.setId("A");
        try {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> batchRepository.save(record))
                    .isInstanceOf(org.springframework.web.client.ResourceAccessException.class);
        } finally { batchRepository.stop(); }
        var direct = new com.barclays.trade.repository.CouchDbIdempotencyRepository(couch, Duration.ZERO);
        try { direct.save(record); org.mockito.Mockito.verify(couch).save("idempotency", record, IdempotencyRecord.class); }
        finally { direct.stop(); }
    }

    @Test void sameIdContendersAreNeverCombinedIntoOneSuccessfulWrite() throws Exception {
        var couch = org.mockito.Mockito.mock(com.barclays.trade.repository.CouchDbRepository.class);
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        org.mockito.Mockito.when(couch.saveBatch(org.mockito.ArgumentMatchers.eq("idempotency"), org.mockito.ArgumentMatchers.anyList()))
                .thenAnswer(call -> java.util.List.of(new com.barclays.trade.repository.CouchDbRepository.BulkResult("SAME",
                        calls.incrementAndGet() == 1 ? "1-winner" : null, calls.get() == 1 ? null : "conflict")));
        var batchRepository = new com.barclays.trade.repository.CouchDbIdempotencyRepository(couch, Duration.ofMillis(100));
        var first = new IdempotencyRecord(); first.setId("SAME"); var second = new IdempotencyRecord(); second.setId("SAME");
        try (var pool = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var a = pool.submit(() -> batchRepository.save(first)); var b = pool.submit(() -> batchRepository.save(second));
            int successes = 0, conflicts = 0;
            for (var result : java.util.List.of(a, b)) {
                try { result.get(5, java.util.concurrent.TimeUnit.SECONDS); successes++; }
                catch (java.util.concurrent.ExecutionException failure) {
                    assertThat(failure.getCause()).isInstanceOf(org.springframework.web.client.HttpClientErrorException.class); conflicts++;
                }
            }
            assertThat(successes).isEqualTo(1); assertThat(conflicts).isEqualTo(1);
            org.mockito.Mockito.verify(couch, org.mockito.Mockito.times(2)).saveBatch(org.mockito.ArgumentMatchers.eq("idempotency"),
                    org.mockito.ArgumentMatchers.argThat(documents -> documents.size() == 1));
        } finally { batchRepository.stop(); }
    }

    @Test void interruptedQueuedCallerDoesNotLeaveAnUnacknowledgedWriteQueued() throws Exception {
        var couch = org.mockito.Mockito.mock(com.barclays.trade.repository.CouchDbRepository.class);
        var batchRepository = new com.barclays.trade.repository.CouchDbIdempotencyRepository(couch, Duration.ofMillis(100));
        var record = new IdempotencyRecord(); record.setId("INTERRUPTED");
        var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
        Thread caller = new Thread(() -> {
            Thread.currentThread().interrupt();
            try { batchRepository.save(record); } catch (RuntimeException interrupted) { failure.set(interrupted); }
        });
        try {
            caller.start(); caller.join(2000); assertThat(caller.isAlive()).isFalse();
            assertThat(failure.get()).isInstanceOf(org.springframework.web.client.ResourceAccessException.class);
        } finally { batchRepository.stop(); }
        org.mockito.Mockito.verifyNoInteractions(couch);
    }

    @Test void freshAcquiredLeaseStartsWithoutAnotherDatabaseRenewal() {
        var spy = org.mockito.Mockito.spy(service);
        var acquired = spy.claim("FAST-LEASE", "INGESTION", "hash", "worker");
        org.mockito.Mockito.clearInvocations(spy);
        var heartbeat = new IdempotencyLeaseHeartbeat(spy, Duration.ofSeconds(60));
        try (var guard = heartbeat.start(acquired.claim())) {
            assertThat(guard.isCurrent()).isTrue();
            org.mockito.Mockito.verifyNoInteractions(spy);
        } finally { heartbeat.stop(); }
    }

    @Test void delayedHandoffStillChecksDatabaseOwnershipAndRejectsAnExpiredLease() {
        var acquired = service.claim("EXPIRED-LEASE", "INGESTION", "hash", "worker");
        var stored = repository.findById(acquired.claim().documentId());
        stored.setLeaseExpiresAt(Instant.now().minusSeconds(1)); repository.save(stored);
        var old = acquired.claim();
        var delayed = new IdempotencyService.Claim(old.documentId(), old.messageId(), old.stage(), old.ownerId(),
                old.fencingToken(), old.payloadHash(), old.revision(), old.createdAt(), Instant.now().minusSeconds(1), old.attemptCount());
        var heartbeat = new IdempotencyLeaseHeartbeat(service, Duration.ofSeconds(60));
        try (var guard = heartbeat.start(delayed)) {
            assertThat(guard.isCurrent()).isFalse();
            org.assertj.core.api.Assertions.assertThatThrownBy(guard::assertCurrent).isInstanceOf(TransientIngestionException.class);
        } finally { heartbeat.stop(); }
    }

    @Test void longRunningLeaseStillRenewsAndStopsWhenRenewalFails() throws Exception {
        var claims = org.mockito.Mockito.mock(IdempotencyService.class);
        var claim = new IdempotencyService.Claim("ID", "MID", "INGESTION", "worker", 1L, "hash", "1-leased",
                Instant.now(), Instant.now().plusSeconds(1), 1L);
        var expiry = Instant.now().plusSeconds(1);
        var acquired = new IdempotencyService.ClaimResult(IdempotencyService.Outcome.ACQUIRED, claim, expiry, null);
        org.mockito.Mockito.when(claims.renew(claim)).thenReturn(
                new IdempotencyService.TransitionResult(IdempotencyService.TransitionOutcome.STALE_CLAIM, null));
        var heartbeat = new IdempotencyLeaseHeartbeat(claims, Duration.ofMillis(300));
        try (var guard = heartbeat.start(acquired.claim())) {
            assertThat(guard.isCurrent()).isTrue();
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(2)).until(() -> !guard.isCurrent());
            org.mockito.Mockito.verify(claims, org.mockito.Mockito.atLeastOnce()).renew(claim);
        } finally { heartbeat.stop(); }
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
