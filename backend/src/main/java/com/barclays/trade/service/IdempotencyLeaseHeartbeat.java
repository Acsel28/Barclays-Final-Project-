package com.barclays.trade.service;

import com.barclays.trade.service.IdempotencyService.Claim;
import com.barclays.trade.service.IdempotencyService.TransitionOutcome;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Renews an active claim during work; a missed renewal makes the handler stop before persistence. */
@Component
public class IdempotencyLeaseHeartbeat {
    private final IdempotencyService idempotency;
    private final long intervalMillis;
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(task -> {
        Thread thread = new Thread(task, "idempotency-lease-heartbeat");
        thread.setDaemon(true);
        return thread;
    });

    public IdempotencyLeaseHeartbeat(IdempotencyService idempotency,
                                     @Value("${app.idempotency.lease-duration:60s}") Duration leaseDuration) {
        this.idempotency = idempotency;
        this.intervalMillis = Math.max(100, leaseDuration.toMillis() / 3);
    }

    private void schedule(Guard guard) {
        guard.future = executor.scheduleAtFixedRate(guard::renew, intervalMillis, intervalMillis,
                TimeUnit.MILLISECONDS);
    }

    public Guard start(Claim claim) {
        Guard guard = new Guard(claim);
        // The acquired revision/expiry already proves ownership until that deadline.
        Instant expiry = claim == null ? null : claim.leaseExpiresAt();
        if (claim != null && claim.revision() != null && expiry != null
                && expiry.isAfter(Instant.now().plusMillis(intervalMillis))) guard.expiresAt = expiry;
        else guard.renew(); // Legacy claims or delayed handoffs still verify against CouchDB.
        schedule(guard);
        return guard;
    }

    @PreDestroy
    void stop() { executor.shutdownNow(); }

    public final class Guard implements AutoCloseable {
        private final Claim claim;
        private final AtomicBoolean current = new AtomicBoolean(true);
        private ScheduledFuture<?> future;
        private volatile Instant expiresAt;

        private Guard(Claim claim) { this.claim = claim; }
        private void renew() {
            try {
                var renewed = idempotency.renew(claim);
                if (renewed.outcome() != TransitionOutcome.RENEWED || renewed.status() == null) current.set(false);
                else expiresAt = renewed.status().leaseExpiresAt();
            } catch (RuntimeException failure) {
                current.set(false);
            }
        }
        public boolean isCurrent() {
            Instant expiry = expiresAt;
            return current.get() && expiry != null && expiry.isAfter(Instant.now());
        }
        public void assertCurrent() {
            if (!isCurrent()) throw new TransientIngestionException("Idempotency lease renewal failed or claim became stale.");
        }
        @Override public void close() { if (future != null) future.cancel(false); }
    }
}
