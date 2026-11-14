package com.barclays.trade.service;

import com.capstone.events.Stages;
import com.capstone.events.model.MessageHeader;
import com.capstone.events.model.TradeMessage;
import com.capstone.events.model.TradeStpValidatedMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.Acknowledgment;

import java.time.Instant;
import java.util.List;

import static com.barclays.trade.service.IdempotencyService.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class TradeDecisionListenerTests {
    @Test void confirmationGroupAcknowledgesFailWithoutClaimingOrRunningConfirmation() {
        var validator = mock(StpValidatedEventValidator.class);
        var processing = mock(TradeDecisionStageService.class);
        var idempotency = mock(IdempotencyService.class);
        var heartbeat = mock(IdempotencyLeaseHeartbeat.class);
        var listener = new TradeConfirmationListener(validator, processing, idempotency, heartbeat);
        var record = record();
        when(validator.parseAndValidate(record, Stages.CONFIRMATION)).thenReturn(event(TradeStpValidatedMessage.Status.FAIL));
        var acknowledgment = mock(Acknowledgment.class);

        listener.onStpValidated(record, acknowledgment);

        verify(acknowledgment).acknowledge();
        verifyNoInteractions(idempotency, heartbeat, processing);
    }

    @Test void exceptionGroupAcknowledgesPassWithoutClaimingOrCreatingException() {
        var validator = mock(StpValidatedEventValidator.class);
        var processing = mock(TradeDecisionStageService.class);
        var idempotency = mock(IdempotencyService.class);
        var heartbeat = mock(IdempotencyLeaseHeartbeat.class);
        var listener = new TradeExceptionCreationListener(validator, processing, idempotency, heartbeat);
        var record = record();
        when(validator.parseAndValidate(record, Stages.EXCEPTION_CREATION)).thenReturn(event(TradeStpValidatedMessage.Status.PASS));
        var acknowledgment = mock(Acknowledgment.class);

        listener.onStpValidated(record, acknowledgment);

        verify(acknowledgment).acknowledge();
        verifyNoInteractions(idempotency, heartbeat, processing);
    }

    @Test void matchingOutcomeUsesItsOwnPersistentIdempotencyStageAndAcknowledgesAfterCompletion() {
        var validator = mock(StpValidatedEventValidator.class);
        var processing = mock(TradeDecisionStageService.class);
        var idempotency = mock(IdempotencyService.class);
        var heartbeat = mock(IdempotencyLeaseHeartbeat.class);
        var guard = mock(IdempotencyLeaseHeartbeat.Guard.class);
        when(guard.isCurrent()).thenReturn(true);
        when(heartbeat.start(any())).thenReturn(guard);
        Claim claim = new Claim("idem::CONFIRMATION::MSG-1", "MSG-1", Stages.CONFIRMATION, "owner", 1,
                TradeRawIngestionListener.sha256("payload"));
        when(idempotency.claim(eq("MSG-1"), eq(Stages.CONFIRMATION), anyString(), anyString()))
                .thenReturn(new ClaimResult(Outcome.ACQUIRED, claim, Instant.now(), null));
        when(idempotency.complete(claim)).thenReturn(new TransitionResult(TransitionOutcome.COMPLETED, null));
        when(processing.confirm(any(), eq("payload"), anyString(), eq(1L), any()))
                .thenReturn(new TradeDecisionStageService.Result(TradeDecisionStageService.Result.Outcome.COMPLETED, "ok"));
        var listener = new TradeConfirmationListener(validator, processing, idempotency, heartbeat);
        var record = record();
        when(validator.parseAndValidate(record, Stages.CONFIRMATION)).thenReturn(event(TradeStpValidatedMessage.Status.PASS));
        var acknowledgment = mock(Acknowledgment.class);

        listener.onStpValidated(record, acknowledgment);

        verify(idempotency).claim(eq("MSG-1"), eq(Stages.CONFIRMATION), anyString(), anyString());
        verify(idempotency).complete(claim);
        verify(acknowledgment).acknowledge();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = Outcome.class,
            names = {"ALREADY_COMPLETED", "IN_PROGRESS", "PAYLOAD_CONFLICT", "RETRYABLE_CONTENTION"})
    void bothGroupsReconcilePersistentClaimOutcomesWithoutBusinessSideEffects(Outcome outcome) {
        for (boolean pass : new boolean[]{true, false}) {
            var validator = mock(StpValidatedEventValidator.class);
            var processing = mock(TradeDecisionStageService.class);
            var idempotency = mock(IdempotencyService.class);
            var heartbeat = mock(IdempotencyLeaseHeartbeat.class);
            var record = record();
            String stage = pass ? Stages.CONFIRMATION : Stages.EXCEPTION_CREATION;
            when(validator.parseAndValidate(record, stage)).thenReturn(event(pass
                    ? TradeStpValidatedMessage.Status.PASS : TradeStpValidatedMessage.Status.FAIL));
            when(idempotency.claim(anyString(), eq(stage), anyString(), anyString()))
                    .thenReturn(new ClaimResult(outcome, null, null, null));
            var acknowledgment = mock(Acknowledgment.class);
            Runnable run = () -> {
                if (pass) new TradeConfirmationListener(validator, processing, idempotency, heartbeat)
                        .onStpValidated(record, acknowledgment);
                else new TradeExceptionCreationListener(validator, processing, idempotency, heartbeat)
                        .onStpValidated(record, acknowledgment);
            };
            if (outcome == Outcome.ALREADY_COMPLETED) {
                run.run();
                verify(acknowledgment).acknowledge();
            } else {
                org.assertj.core.api.Assertions.assertThatThrownBy(run::run).isInstanceOf(
                        outcome == Outcome.PAYLOAD_CONFLICT ? PermanentIngestionException.class
                                : TransientIngestionException.class);
                verifyNoInteractions(acknowledgment);
            }
            verifyNoInteractions(processing, heartbeat);
        }
    }

    @Test void leaseRenewalFailureStopsBothGroupsBeforeBusinessProcessingAndDoesNotAcknowledge() {
        for (boolean pass : new boolean[]{true, false}) {
            var validator = mock(StpValidatedEventValidator.class);
            var processing = mock(TradeDecisionStageService.class);
            var idempotency = mock(IdempotencyService.class);
            var heartbeat = mock(IdempotencyLeaseHeartbeat.class);
            var guard = mock(IdempotencyLeaseHeartbeat.Guard.class);
            when(guard.isCurrent()).thenReturn(false);
            when(heartbeat.start(any())).thenReturn(guard);
            String stage = pass ? Stages.CONFIRMATION : Stages.EXCEPTION_CREATION;
            Claim claim = new Claim("idem", "MSG-1", stage, "owner", 1, "hash");
            when(idempotency.claim(anyString(), eq(stage), anyString(), anyString()))
                    .thenReturn(new ClaimResult(Outcome.ACQUIRED, claim, null, null));
            var record = record();
            when(validator.parseAndValidate(record, stage)).thenReturn(event(pass
                    ? TradeStpValidatedMessage.Status.PASS : TradeStpValidatedMessage.Status.FAIL));
            var ack = mock(Acknowledgment.class);
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> {
                if (pass) new TradeConfirmationListener(validator, processing, idempotency, heartbeat).onStpValidated(record, ack);
                else new TradeExceptionCreationListener(validator, processing, idempotency, heartbeat).onStpValidated(record, ack);
            }).isInstanceOf(TransientIngestionException.class);
            verifyNoInteractions(processing, ack);
            verify(idempotency, never()).complete(any());
        }
    }

    private static ConsumerRecord<String, String> record() {
        return new ConsumerRecord<>("stp.validated", 0, 0L, "TRD-1", "payload");
    }
    private static TradeStpValidatedMessage event(TradeStpValidatedMessage.Status status) {
        return new TradeStpValidatedMessage(new MessageHeader("MSG-1", "CORR-1", com.capstone.events.EventType.NEW_TRADE,
                "capstone-fpml-json-1.0", Instant.parse("2026-11-14T10:00:00Z")),
                new TradeMessage.Trade("TRD-1", 1, null, "FX_OPTION", null, null, null, List.of(),
                        new TradeMessage.Economics(null, "USD", null, null, null, null, null, null), null),
                new TradeStpValidatedMessage.StpResult(status, status == TradeStpValidatedMessage.Status.PASS
                        ? List.of() : List.of(new TradeStpValidatedMessage.Reason("RULE", "Failed"))));
    }
}
