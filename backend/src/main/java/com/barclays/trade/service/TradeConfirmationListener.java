package com.barclays.trade.service;

import com.capstone.events.Stages;
import com.capstone.events.model.TradeStpValidatedMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.UUID;

import static com.barclays.trade.service.IdempotencyService.TransitionOutcome;

/** PASS-only confirmation-group handler for phase-0 stp.validated records. */
@Component
public class TradeConfirmationListener {
    private final StpValidatedEventValidator validator;
    private final TradeDecisionStageService processing;
    private final IdempotencyService idempotency;
    private final IdempotencyLeaseHeartbeat heartbeat;

    public TradeConfirmationListener(StpValidatedEventValidator validator, TradeDecisionStageService processing,
                                     IdempotencyService idempotency, IdempotencyLeaseHeartbeat heartbeat) {
        this.validator = validator;
        this.processing = processing;
        this.idempotency = idempotency;
        this.heartbeat = heartbeat;
    }

    @KafkaListener(topics = "${app.kafka.stp-validated-topic:stp.validated}", groupId = "confirmation-group")
    public void onStpValidated(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        IdempotencyService.Claim claim = null;
        try {
            TradeStpValidatedMessage event = validator.parseAndValidate(record, Stages.CONFIRMATION);
            if (event.stpResult().status() != TradeStpValidatedMessage.Status.PASS) {
                acknowledgment.acknowledge();
                return;
            }
            String hash = TradeRawIngestionListener.sha256(record.value());
            var claimed = idempotency.claim(event.messageHeader().messageId(), Stages.CONFIRMATION, hash,
                    UUID.randomUUID().toString());
            switch (claimed.outcome()) {
                case ALREADY_COMPLETED -> { acknowledgment.acknowledge(); return; }
                case IN_PROGRESS -> throw transientFailure("Confirmation is owned by an active lease.");
                case PAYLOAD_CONFLICT -> throw permanent("Same messageId has different confirmation-stage content.");
                case RETRYABLE_CONTENTION -> throw transientFailure("Confirmation claim contention exceeded bounded CAS.");
                case ACQUIRED -> claim = claimed.claim();
            }
            Phase0RetrySimulation.failFirstAttemptIfRequested(record, claimed, Stages.CONFIRMATION);
            try (IdempotencyLeaseHeartbeat.Guard lease = heartbeat.start(claim)) {
                if (!lease.isCurrent()) throw transientFailure("Idempotency lease renewal failed or claim became stale.");
                processing.confirm(event, record.value(), hash, claim.fencingToken(), lease::isCurrent);
                if (!lease.isCurrent()) throw transientFailure("Idempotency lease renewal failed or claim became stale.");
                var completed = idempotency.complete(claim);
                if (completed.outcome() != TransitionOutcome.COMPLETED) {
                    throw transientFailure("Could not complete current confirmation claim: " + completed.outcome());
                }
            }
            acknowledgment.acknowledge();
        } catch (PermanentIngestionException failure) {
            failBestEffort(claim, failure);
            throw failure;
        } catch (TransientIngestionException failure) {
            failBestEffort(claim, failure);
            throw failure;
        } catch (RuntimeException failure) {
            failBestEffort(claim, failure);
            throw new TransientIngestionException("Confirmation stage infrastructure failed.", failure,
                    Stages.CONFIRMATION);
        }
    }

    private void failBestEffort(IdempotencyService.Claim claim, RuntimeException failure) {
        if (claim == null) return;
        try { idempotency.fail(claim, failure.toString()); } catch (RuntimeException ignored) { }
    }
    private static PermanentIngestionException permanent(String message) {
        return new PermanentIngestionException(message, Stages.CONFIRMATION);
    }
    private static TransientIngestionException transientFailure(String message) {
        return new TransientIngestionException(message, Stages.CONFIRMATION);
    }
}
