package com.barclays.trade.service;

import com.capstone.events.EventHeaders;
import com.capstone.events.Stages;
import com.capstone.events.model.ExceptionClassifiedMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static com.barclays.trade.service.IdempotencyService.TransitionOutcome;

/** Deterministic work-item linker and compliance-review side-event producer. */
@Component
public class WorkItemLinkingListener {
    private final ExceptionPipelineEventValidator validator;
    private final ExceptionPipelineStageService processing;
    private final IdempotencyService idempotency;
    private final IdempotencyLeaseHeartbeat heartbeat;

    public WorkItemLinkingListener(ExceptionPipelineEventValidator validator,
                                   ExceptionPipelineStageService processing,
                                   IdempotencyService idempotency, IdempotencyLeaseHeartbeat heartbeat) {
        this.validator = validator;
        this.processing = processing;
        this.idempotency = idempotency;
        this.heartbeat = heartbeat;
    }

    @KafkaListener(topics = "${app.kafka.exception-classified-topic:exception.classified}", groupId = "workitem-group")
    public void onExceptionClassified(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        IdempotencyService.Claim claim = null;
        try {
            ExceptionClassifiedMessage event = validator.parseClassified(record);
            String hash = TradeRawIngestionListener.sha256(record.value());
            var result = idempotency.claim(event.messageHeader().messageId(), Stages.WORKITEM_LINKING, hash,
                    UUID.randomUUID().toString());
            switch (result.outcome()) {
                case ALREADY_COMPLETED -> { acknowledgment.acknowledge(); return; }
                case IN_PROGRESS -> throw transientFailure("Work-item linking is owned by an active lease.");
                case PAYLOAD_CONFLICT -> throw permanent("Same messageId has different work-item payload.");
                case RETRYABLE_CONTENTION -> throw transientFailure("Work-item claim contention exceeded bounded CAS.");
                case ACQUIRED -> claim = result.claim();
            }
            Phase0RetrySimulation.failFirstAttemptIfRequested(record, result, Stages.WORKITEM_LINKING);
            try (IdempotencyLeaseHeartbeat.Guard lease = heartbeat.start(claim)) {
                if (!lease.isCurrent()) throw transientFailure("Work-item lease renewal failed or claim is stale.");
                processing.linkWorkItem(event, header(record, EventHeaders.EVENT_TYPE), hash,
                        claim.fencingToken(), lease::isCurrent);
                if (!lease.isCurrent()) throw transientFailure("Work-item lease renewal failed or claim is stale.");
                var completed = idempotency.complete(claim);
                if (completed.outcome() != TransitionOutcome.COMPLETED) {
                    throw transientFailure("Could not complete work-item claim: " + completed.outcome());
                }
            }
            acknowledgment.acknowledge();
        } catch (PermanentIngestionException | TransientIngestionException failure) {
            failBestEffort(claim, failure);
            throw failure;
        } catch (RuntimeException failure) {
            failBestEffort(claim, failure);
            throw new TransientIngestionException("Work-item linking infrastructure failed.", failure, Stages.WORKITEM_LINKING);
        }
    }

    private void failBestEffort(IdempotencyService.Claim claim, RuntimeException failure) {
        if (claim != null) try { idempotency.fail(claim, failure.toString()); } catch (RuntimeException ignored) { }
    }
    private static String header(ConsumerRecord<String, String> record, String name) {
        var header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
    private static PermanentIngestionException permanent(String message) { return new PermanentIngestionException(message, Stages.WORKITEM_LINKING); }
    private static TransientIngestionException transientFailure(String message) { return new TransientIngestionException(message, Stages.WORKITEM_LINKING); }
}
