package com.barclays.trade.service;

import com.capstone.events.Stages;
import com.capstone.events.model.TradeStpValidatedMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.UUID;

import static com.barclays.trade.service.IdempotencyService.TransitionOutcome;

/** FAIL-only exception-group handler. It does not classify, link work items or create confirmations. */
@Component
public class TradeExceptionCreationListener {
    private final StpValidatedEventValidator validator;
    private final TradeDecisionStageService processing;
    private final IdempotencyService idempotency;
    private final IdempotencyLeaseHeartbeat heartbeat;

    public TradeExceptionCreationListener(StpValidatedEventValidator validator, TradeDecisionStageService processing,
                                          IdempotencyService idempotency, IdempotencyLeaseHeartbeat heartbeat) {
        this.validator = validator;
        this.processing = processing;
        this.idempotency = idempotency;
        this.heartbeat = heartbeat;
    }

    @KafkaListener(topics = "${app.kafka.stp-validated-topic:stp.validated}", groupId = "exception-group")
    public void onStpValidated(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        IdempotencyService.Claim claim = null;
        try {
            TradeStpValidatedMessage event = validator.parseAndValidate(record, Stages.EXCEPTION_CREATION);
            if (event.stpResult().status() != TradeStpValidatedMessage.Status.FAIL) {
                acknowledgment.acknowledge();
                return;
            }
            String hash = TradeRawIngestionListener.sha256(record.value());
            var claimed = idempotency.claim(event.messageHeader().messageId(), Stages.EXCEPTION_CREATION, hash,
                    UUID.randomUUID().toString());
            switch (claimed.outcome()) {
                case ALREADY_COMPLETED -> { acknowledgment.acknowledge(); return; }
                case IN_PROGRESS -> throw transientFailure("Exception creation is owned by an active lease.");
                case PAYLOAD_CONFLICT -> throw permanent("Same messageId has different exception-stage content.");
                case RETRYABLE_CONTENTION -> throw transientFailure("Exception claim contention exceeded bounded CAS.");
                case ACQUIRED -> claim = claimed.claim();
            }
            Phase0RetrySimulation.failFirstAttemptIfRequested(record, claimed, Stages.EXCEPTION_CREATION);
            try (IdempotencyLeaseHeartbeat.Guard lease = heartbeat.start(claim)) {
                if (!lease.isCurrent()) throw transientFailure("Idempotency lease renewal failed or claim became stale.");
                processing.createException(event, record.value(), hash, claim.fencingToken(), lease::isCurrent);
                if (!lease.isCurrent()) throw transientFailure("Idempotency lease renewal failed or claim became stale.");
                var completed = idempotency.complete(claim);
                if (completed.outcome() != TransitionOutcome.COMPLETED) {
                    throw transientFailure("Could not complete current exception claim: " + completed.outcome());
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
            throw new TransientIngestionException("Exception creation infrastructure failed.", failure,
                    Stages.EXCEPTION_CREATION);
        }
    }

    private void failBestEffort(IdempotencyService.Claim claim, RuntimeException failure) {
        if (claim == null) return;
        try { idempotency.fail(claim, failure.toString()); } catch (RuntimeException ignored) { }
    }
    private static PermanentIngestionException permanent(String message) {
        return new PermanentIngestionException(message, Stages.EXCEPTION_CREATION);
    }
    private static TransientIngestionException transientFailure(String message) {
        return new TransientIngestionException(message, Stages.EXCEPTION_CREATION);
    }
}
