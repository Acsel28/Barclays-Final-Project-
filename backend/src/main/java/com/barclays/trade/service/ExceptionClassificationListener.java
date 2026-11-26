package com.barclays.trade.service;

import com.capstone.events.Stages;
import com.capstone.events.model.ExceptionCreatedMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.UUID;

import static com.barclays.trade.service.IdempotencyService.TransitionOutcome;

/** Classification-only consumer; work-item creation runs in its own downstream group. */
@Component
public class ExceptionClassificationListener {
    private final ExceptionPipelineEventValidator validator;
    private final ExceptionPipelineStageService processing;
    private final IdempotencyService idempotency;
    private final IdempotencyLeaseHeartbeat heartbeat;

    public ExceptionClassificationListener(ExceptionPipelineEventValidator validator,
                                           ExceptionPipelineStageService processing,
                                           IdempotencyService idempotency, IdempotencyLeaseHeartbeat heartbeat) {
        this.validator = validator;
        this.processing = processing;
        this.idempotency = idempotency;
        this.heartbeat = heartbeat;
    }

    @KafkaListener(topics = "${app.kafka.exception-created-topic:exception.created}", groupId = "classification-group")
    public void onExceptionCreated(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        IdempotencyService.Claim claim = null;
        try {
            ExceptionCreatedMessage event = validator.parseCreated(record);
            String hash = TradeRawIngestionListener.sha256(record.value());
            var result = idempotency.claim(event.messageHeader().messageId(), Stages.CLASSIFICATION, hash,
                    UUID.randomUUID().toString());
            switch (result.outcome()) {
                case ALREADY_COMPLETED -> { acknowledgment.acknowledge(); return; }
                case IN_PROGRESS -> throw transientFailure("Classification is owned by an active lease.");
                case PAYLOAD_CONFLICT -> throw permanent("Same messageId has different classification payload.");
                case RETRYABLE_CONTENTION -> throw transientFailure("Classification claim contention exceeded bounded CAS.");
                case ACQUIRED -> claim = result.claim();
            }
            Phase0RetrySimulation.failFirstAttemptIfRequested(record, result, Stages.CLASSIFICATION);
            try (IdempotencyLeaseHeartbeat.Guard lease = heartbeat.start(claim)) {
                if (!lease.isCurrent()) throw transientFailure("Classification lease renewal failed or claim is stale.");
                processing.classify(event, header(record, com.capstone.events.EventHeaders.EVENT_TYPE), record.value(),
                        hash, claim.fencingToken(), lease::isCurrent);
                if (!lease.isCurrent()) throw transientFailure("Classification lease renewal failed or claim is stale.");
                var completed = idempotency.complete(claim);
                if (completed.outcome() != TransitionOutcome.COMPLETED) {
                    throw transientFailure("Could not complete classification claim: " + completed.outcome());
                }
            }
            acknowledgment.acknowledge();
        } catch (PermanentIngestionException | TransientIngestionException failure) {
            failBestEffort(claim, failure);
            throw failure;
        } catch (RuntimeException failure) {
            failBestEffort(claim, failure);
            throw new TransientIngestionException("Exception classification infrastructure failed.", failure, Stages.CLASSIFICATION);
        }
    }

    private void failBestEffort(IdempotencyService.Claim claim, RuntimeException failure) {
        if (claim != null) try { idempotency.fail(claim, failure.toString()); } catch (RuntimeException ignored) { }
    }
    private static String header(ConsumerRecord<String, String> record, String name) {
        var header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), java.nio.charset.StandardCharsets.UTF_8);
    }
    private static PermanentIngestionException permanent(String message) { return new PermanentIngestionException(message, Stages.CLASSIFICATION); }
    private static TransientIngestionException transientFailure(String message) { return new TransientIngestionException(message, Stages.CLASSIFICATION); }
}
