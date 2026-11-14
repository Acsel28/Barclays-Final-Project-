package com.barclays.trade.service;

import com.barclays.trade.service.IdempotencyService.Claim;
import com.barclays.trade.service.IdempotencyService.TransitionOutcome;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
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

    public Guard start(Claim claim) {
        Guard guard = new Guard(claim);
        guard.renew();
        guard.future = executor.scheduleAtFixedRate(guard::renew, intervalMillis, intervalMillis,
                TimeUnit.MILLISECONDS);
        return guard;
    }

    @PreDestroy
    void stop() { executor.shutdownNow(); }

    public final class Guard implements AutoCloseable {
        private final Claim claim;
        private final AtomicBoolean current = new AtomicBoolean(true);
        private ScheduledFuture<?> future;

        private Guard(Claim claim) { this.claim = claim; }
        private void renew() {
            try {
                if (idempotency.renew(claim).outcome() != TransitionOutcome.RENEWED) current.set(false);
            } catch (RuntimeException failure) {
                current.set(false);
            }
        }
        public boolean isCurrent() { return current.get(); }
        public void assertCurrent() {
            if (!isCurrent()) throw new TransientIngestionException("Idempotency lease renewal failed or claim became stale.");
        }
        @Override public void close() { if (future != null) future.cancel(false); }
    }
}
