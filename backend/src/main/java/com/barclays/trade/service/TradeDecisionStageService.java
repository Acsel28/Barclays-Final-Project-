package com.barclays.trade.service;

import com.barclays.trade.enums.TradeStatus;
import com.barclays.trade.model.Confirmation;
import com.barclays.trade.model.Trade;
import com.barclays.trade.model.TradeException;
import com.barclays.trade.repository.ConfirmationRepository;
import com.barclays.trade.repository.TradeRepository;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import com.capstone.events.model.TradeEnrichedMessage;
import com.capstone.events.model.TradeStpValidatedMessage;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClientResponseException;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.BooleanSupplier;

/** Coordinates the PASS and FAIL outcomes without combining their business paths. */
@Service
public class TradeDecisionStageService {
    private static final int MAX_CAS_ATTEMPTS = 8;
    private final TradeRepository trades;
    private final ConfirmationRepository confirmations;
    private final ConfirmationService confirmationService;
    private final ExceptionService exceptionService;
    private final ConfirmationGeneratedOutboxFactory confirmationEvents;
    private final ExceptionCreatedOutboxFactory exceptionEvents;
    private final ObjectMapper mapper;

    public TradeDecisionStageService(TradeRepository trades, ConfirmationRepository confirmations,
                                     ConfirmationService confirmationService, ExceptionService exceptionService,
                                     ConfirmationGeneratedOutboxFactory confirmationEvents,
                                     ExceptionCreatedOutboxFactory exceptionEvents, ObjectMapper mapper) {
        this.trades = trades;
        this.confirmations = confirmations;
        this.confirmationService = confirmationService;
        this.exceptionService = exceptionService;
        this.confirmationEvents = confirmationEvents;
        this.exceptionEvents = exceptionEvents;
        this.mapper = mapper;
    }

    public Result confirm(TradeStpValidatedMessage event, String raw, String hash, long fence,
                          BooleanSupplier claimCurrent) {
        if (event.stpResult().status() != TradeStpValidatedMessage.Status.PASS) {
            throw new PermanentIngestionException("Confirmation requires STP PASS.", Stages.CONFIRMATION);
        }
        Trade current = trades.findById(event.trade().tradeId());
        if (current != null && (current.getStatus() == TradeStatus.CANCELLED || TradeIngestionService.cancellationPending(current))) {
            confirmationService.reconcileCancelledKafkaConfirmation(event.trade().tradeId(),
                    event.trade().version(), claimCurrent);
            return Result.skipped("CANCEL does not generate a confirmation; delayed decisions are retired.");
        }
        Trade base = requireMatchingTrade(event, raw, hash, true);
        if (event.messageHeader().eventType() == com.capstone.events.EventType.CANCEL) {
            return Result.skipped("CANCEL does not generate a confirmation.");
        }
        String template = templateFor(base, event);
        assertCurrent(claimCurrent, Stages.CONFIRMATION);
        Confirmation confirmation = confirmationService.generateForKafka(base, template, claimCurrent);
        Trade.OutboxIntent intent = confirmationEvents.create(event, confirmation);
        int version = event.trade().version();
        assertCurrent(claimCurrent, Stages.CONFIRMATION);
        confirmations.supersedeOlderKafkaConfirmations(event.trade().tradeId(), version, claimCurrent);
        persistTradeOutcome(event, hash, fence, claimCurrent, true, confirmation.getConfirmationId(), null, intent);
        return Result.completed("Confirmation and output intent persisted.");
    }

    public Result createException(TradeStpValidatedMessage event, String raw, String hash, long fence,
                                  BooleanSupplier claimCurrent) {
        if (event.stpResult().status() != TradeStpValidatedMessage.Status.FAIL) {
            throw new PermanentIngestionException("Exception creation requires STP FAIL.", Stages.EXCEPTION_CREATION);
        }
        requireMatchingTrade(event, raw, hash, false);
        if (event.messageHeader().eventType() == com.capstone.events.EventType.CANCEL) {
            return Result.skipped("CANCEL does not create an exception.");
        }
        List<String> reasons = event.stpResult().reasons().stream()
                .map(TradeStpValidatedMessage.Reason::message).toList();
        assertCurrent(claimCurrent, Stages.EXCEPTION_CREATION);
        TradeException exception = exceptionService.createForKafka(event.trade().tradeId(), event.trade().version(),
                reasons, fence, hash, claimCurrent);
        Trade.OutboxIntent intent = exceptionEvents.create(event, exception);
        persistTradeOutcome(event, hash, fence, claimCurrent, false, null, exception.getExceptionId(), intent);
        return Result.completed("Exception and output intent persisted.");
    }

    private Trade requireMatchingTrade(TradeStpValidatedMessage event, String raw, String hash, boolean pass) {
        Trade trade = trades.findById(event.trade().tradeId());
        if (trade == null) throw new TransientIngestionException("STP trade is not yet present in CouchDB.", stage(pass));
        if (!Objects.equals(trade.getMessageId(), event.messageHeader().messageId())
                || !Objects.equals(trade.getCorrelationId(), event.messageHeader().correlationId())
                || !Objects.equals(trade.getSchemaVersion(), event.messageHeader().schemaVersion())
                || trade.canonicalTerms().source() != Trade.TradeTermsSource.CONTRACT
                || !TradeMessageMapper.sameContractTerms(trade.canonicalTerms().contractTerms(), event.trade())) {
            throw new PermanentIngestionException("STP event does not match the stored canonical trade.", stage(pass));
        }
        if (!matchesStpIntent(trade, event, hash)
                || !Objects.equals(trade.getStpValidationApproved(), pass)) {
            throw new PermanentIngestionException("STP outcome does not match the persisted validation result.", stage(pass));
        }
        if (raw == null || !Objects.equals(hash, TradeRawIngestionListener.sha256(raw))) {
            throw new PermanentIngestionException("Original STP payload hash is invalid.", stage(pass));
        }
        if (pass && trade.getStatus() != TradeStatus.STP_APPROVED && trade.getStatus() != TradeStatus.CONFIRMED) {
            throw new PermanentIngestionException("Trade is not in an STP-approved state for confirmation.", stage(true));
        }
        if (!pass && trade.getStatus() != TradeStatus.ENRICHED && trade.getStatus() != TradeStatus.EXCEPTION) {
            throw new PermanentIngestionException("Trade is not in an expected state for exception creation.", stage(false));
        }
        return trade;
    }

    private String templateFor(Trade trade, TradeStpValidatedMessage event) {
        String eventId = event.messageHeader().messageId() + "::" + Stages.ENRICHMENT + "::" + Topics.TRADE_ENRICHED;
        if (trade.getOutbox() != null) for (Trade.OutboxIntent intent : trade.getOutbox()) {
            if (!eventId.equals(intent.getEventId()) || !Topics.TRADE_ENRICHED.equals(intent.getTopic())) continue;
            try {
                TradeEnrichedMessage enriched = mapper.readValue(intent.getPayload(), TradeEnrichedMessage.class);
                if (enriched.enrichment() != null && enriched.enrichment().successful()
                        && Objects.equals(enriched.trade(), event.trade())
                        && Objects.equals(enriched.messageHeader().messageId(), event.messageHeader().messageId())
                        && enriched.enrichment().templateId() != null && !enriched.enrichment().templateId().isBlank()) {
                    return enriched.enrichment().templateId();
                }
            } catch (RuntimeException ignored) { /* durable input intent will be inspected on the next retry */ }
        }
        throw new TransientIngestionException("Successful enrichment template intent is not available.", Stages.CONFIRMATION);
    }

    private void persistTradeOutcome(TradeStpValidatedMessage event, String hash, long fence,
                                     BooleanSupplier claimCurrent, boolean pass, String confirmationId,
                                     String exceptionId, Trade.OutboxIntent output) {
        String stage = stage(pass);
        for (int attempt = 0; attempt < MAX_CAS_ATTEMPTS; attempt++) {
            assertCurrent(claimCurrent, stage);
            Trade current = trades.findById(event.trade().tradeId());
            if (current == null) throw new TransientIngestionException("Trade disappeared during stage persistence.", stage);
            if (!Objects.equals(current.getMessageId(), event.messageHeader().messageId())
                    || !Objects.equals(current.getCorrelationId(), event.messageHeader().correlationId())
                    || !Objects.equals(current.getSchemaVersion(), event.messageHeader().schemaVersion())
                    || current.canonicalTerms().source() != Trade.TradeTermsSource.CONTRACT
                    || !TradeMessageMapper.sameContractTerms(current.canonicalTerms().contractTerms(), event.trade())
                    || !Objects.equals(current.getStpValidationApproved(), pass)
                    || !matchesStpIntent(current, event, hash)
                    || (pass && current.getStatus() != TradeStatus.STP_APPROVED
                    && current.getStatus() != TradeStatus.CONFIRMED)
                    || (!pass && current.getStatus() != TradeStatus.ENRICHED
                    && current.getStatus() != TradeStatus.EXCEPTION)) {
                throw new PermanentIngestionException("Trade changed while the decision stage was running.", stage);
            }
            String priorHash = pass ? current.getConfirmationPayloadHash() : current.getExceptionPayloadHash();
            String priorId = pass ? current.getConfirmationId() : current.getExceptionId();
            String wantedId = pass ? confirmationId : exceptionId;
            Trade.OutboxIntent priorIntent = findIntent(current, output.getEventId());
            if (priorHash != null || priorIntent != null || (pass && priorId != null)) {
                if (Objects.equals(priorHash, hash) && Objects.equals(priorId, wantedId)
                        && priorIntent != null && sameIntent(priorIntent, output)) return;
                throw new PermanentIngestionException("Deterministic decision event identity has conflicting stored content.", stage);
            }
            Long previousFence = pass ? current.getConfirmationFencingToken() : current.getExceptionFencingToken();
            if (previousFence != null && fence < previousFence) {
                throw new TransientIngestionException("A newer decision fencing token is persisted.", stage);
            }
            assertCurrent(claimCurrent, stage);
            List<Trade.OutboxIntent> intents = current.getOutbox() == null
                    ? new ArrayList<>() : new ArrayList<>(current.getOutbox());
            intents.add(output);
            current.setOutbox(intents);
            if (pass) {
                current.setConfirmationId(confirmationId);
                current.setConfirmationPayloadHash(hash);
                current.setConfirmationFencingToken(fence);
                current.setStatus(TradeStatus.CONFIRMED);
            } else {
                current.setExceptionId(exceptionId);
                current.setExceptionPayloadHash(hash);
                current.setExceptionFencingToken(fence);
                current.setStatus(TradeStatus.EXCEPTION);
            }
            current.setUpdatedAt(Instant.now());
            try { trades.save(current); return; }
            catch (RestClientResponseException conflict) {
                if (conflict.getStatusCode().value() != 409) throw conflict;
                // The next loop reads the newest _rev and reconciles this deterministic outcome.
            }
        }
        throw new TransientIngestionException("Repeated CouchDB conflicts while persisting decision output intent.", stage);
    }

    private static boolean matchesStpIntent(Trade trade, TradeStpValidatedMessage event, String hash) {
        String id = event.messageHeader().messageId() + "::" + Stages.STP_VALIDATION + "::" + Topics.STP_VALIDATED;
        Trade.OutboxIntent intent = findIntent(trade, id);
        return intent != null && Topics.STP_VALIDATED.equals(intent.getTopic())
                && Objects.equals(event.trade().tradeId(), intent.getKey()) && intent.getPayload() != null
                && Objects.equals(hash, TradeRawIngestionListener.sha256(intent.getPayload()));
    }

    private static Trade.OutboxIntent findIntent(Trade trade, String eventId) {
        if (trade.getOutbox() == null) return null;
        return trade.getOutbox().stream().filter(intent -> eventId.equals(intent.getEventId())).findFirst().orElse(null);
    }
    private static boolean sameIntent(Trade.OutboxIntent left, Trade.OutboxIntent right) {
        return Objects.equals(left.getTopic(), right.getTopic()) && Objects.equals(left.getKey(), right.getKey())
                && Objects.equals(left.getPayload(), right.getPayload()) && Objects.equals(left.getHeaders(), right.getHeaders());
    }
    private static void assertCurrent(BooleanSupplier current, String stage) {
        if (current == null || !current.getAsBoolean()) {
            throw new TransientIngestionException("Decision stage claim is stale or lease renewal failed.", stage);
        }
    }
    private static String stage(boolean pass) { return pass ? Stages.CONFIRMATION : Stages.EXCEPTION_CREATION; }

    public record Result(Outcome outcome, String diagnostic) {
        enum Outcome { COMPLETED, SKIPPED }
        static Result completed(String text) { return new Result(Outcome.COMPLETED, text); }
        static Result skipped(String text) { return new Result(Outcome.SKIPPED, text); }
    }
}
