package com.barclays.trade.repository;

import com.barclays.trade.model.IdempotencyRecord;
import org.springframework.stereotype.Repository;
import org.springframework.web.client.RestClientResponseException;

@Repository
public class CouchDbIdempotencyRepository implements IdempotencyRepository {
    private static final String DATABASE = "idempotency";
    private final CouchDbRepository couchDb;
    private record Pending(IdempotencyRecord record, java.util.concurrent.CompletableFuture<IdempotencyRecord> result) {}
    private final java.util.concurrent.ConcurrentLinkedQueue<Pending> writes = new java.util.concurrent.ConcurrentLinkedQueue<>();
    private final java.util.concurrent.atomic.AtomicBoolean scheduled = new java.util.concurrent.atomic.AtomicBoolean();
    private final java.util.concurrent.atomic.AtomicBoolean stopped = new java.util.concurrent.atomic.AtomicBoolean();
    private final java.util.concurrent.ScheduledExecutorService writer = java.util.concurrent.Executors.newSingleThreadScheduledExecutor(task -> {
        Thread thread = new Thread(task, "idempotency-durable-writer"); thread.setDaemon(true); return thread;
    });
    private final long windowNanos;

    public CouchDbIdempotencyRepository(CouchDbRepository couchDb) {
        this(couchDb, java.time.Duration.ofMillis(2));
    }

    @org.springframework.beans.factory.annotation.Autowired
    public CouchDbIdempotencyRepository(CouchDbRepository couchDb,
            @org.springframework.beans.factory.annotation.Value("${app.idempotency.write-batch-window:2ms}") java.time.Duration window) {
        if (window.isNegative()) throw new IllegalArgumentException("Write batch window cannot be negative.");
        this.couchDb = couchDb; this.windowNanos = window.toNanos();
    }

    /** Returns null only for CouchDB 404; other database failures remain visible to the caller. */
    @Override
    public IdempotencyRecord findById(String id) {
        try {
            return couchDb.findById(DATABASE, id, IdempotencyRecord.class);
        } catch (RestClientResponseException exception) {
            if (exception.getStatusCode().value() == 404) return null;
            throw exception;
        }
    }

    /** CouchDB _rev is retained on the record and provides the compare-and-swap condition. */
    @Override
    public IdempotencyRecord save(IdempotencyRecord record) {
        if (windowNanos == 0) return couchDb.save(DATABASE, record, IdempotencyRecord.class);
        if (record.getId() == null || record.getId().isBlank()) throw new IllegalArgumentException("Document ID is required.");
        if (stopped.get()) throw new IllegalStateException("Idempotency writer has stopped.");
        var pending = new Pending(record, new java.util.concurrent.CompletableFuture<>());
        writes.add(pending); schedule();
        try { return pending.result().get(); }
        catch (InterruptedException interrupted) {
            writes.remove(pending); Thread.currentThread().interrupt();
            throw new org.springframework.web.client.ResourceAccessException("Interrupted while waiting for a durable idempotency write.", new java.io.IOException(interrupted));
        }
        catch (java.util.concurrent.ExecutionException failure) {
            if (failure.getCause() instanceof RuntimeException runtime) throw runtime;
            throw new IllegalStateException("Idempotency write failed.", failure.getCause());
        }
    }

    private void schedule() {
        if (!scheduled.compareAndSet(false, true)) return;
        try { writer.schedule(this::flush, windowNanos, java.util.concurrent.TimeUnit.NANOSECONDS); }
        catch (RuntimeException failure) { scheduled.set(false); failQueued(failure); }
    }

    private void flush() {
        var batch = new java.util.LinkedHashMap<String, Pending>();
        var deferred = new java.util.ArrayList<Pending>();
        try {
            for (int i = 0; i < 64; i++) {
                Pending pending = writes.poll(); if (pending == null) break;
                if (batch.putIfAbsent(pending.record().getId(), pending) != null) deferred.add(pending);
            }
            writes.addAll(deferred); // Same-ID contenders stay separate and retain their own revision checks.
            if (!batch.isEmpty()) {
                var results = couchDb.saveBatch(DATABASE, batch.values().stream().map(Pending::record).toList());
                for (var result : results) {
                    Pending pending = batch.get(result.id());
                    if (result.error() == null) {
                        pending.record().setRev(result.revision()); pending.result().complete(pending.record());
                    } else {
                        var status = "conflict".equals(result.error()) ? org.springframework.http.HttpStatus.CONFLICT
                                : org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE;
                        pending.result().completeExceptionally(new org.springframework.web.client.HttpClientErrorException(status, result.error()));
                    }
                }
            }
        } catch (RuntimeException failure) { batch.values().forEach(pending -> pending.result().completeExceptionally(failure)); }
        finally {
            scheduled.set(false);
            if (!writes.isEmpty()) schedule();
        }
    }

    private void failQueued(RuntimeException failure) {
        Pending pending;
        while ((pending = writes.poll()) != null) pending.result().completeExceptionally(failure);
    }

    @jakarta.annotation.PreDestroy
    public void stop() {
        stopped.set(true); writer.shutdown();
        try { if (!writer.awaitTermination(30, java.util.concurrent.TimeUnit.SECONDS)) writer.shutdownNow(); }
        catch (InterruptedException interrupted) { writer.shutdownNow(); Thread.currentThread().interrupt(); }
        failQueued(new IllegalStateException("Idempotency writer stopped before the write completed."));
    }

}
