package com.barclays.trade.service;

import com.barclays.trade.dto.request.TradeRequest;
import com.barclays.trade.dto.response.TradeProcessingResponse;
import com.barclays.trade.enums.TradeStatus;
import com.barclays.trade.model.*;
import com.barclays.trade.repository.TradeRepository;
import org.springframework.stereotype.Service;
import java.time.Instant;
import java.util.List;

@Service
public class TradeService {
    private final TradeRepository tradeRepository;
    private final ValidationService validationService;
    private final EnrichmentService enrichmentService;
    private final StpValidationService stpValidationService;
    private final ConfirmationService confirmationService;
    private final ExceptionService exceptionService;
    private final WorkItemService workItemService;
    private final AuditService auditService;

    public TradeService(TradeRepository tradeRepository, ValidationService validationService,
                        EnrichmentService enrichmentService, StpValidationService stpValidationService,
                        ConfirmationService confirmationService, ExceptionService exceptionService,
                        WorkItemService workItemService, AuditService auditService) {
        this.tradeRepository = tradeRepository;
        this.validationService = validationService;
        this.enrichmentService = enrichmentService;
        this.stpValidationService = stpValidationService;
        this.confirmationService = confirmationService;
        this.exceptionService = exceptionService;
        this.workItemService = workItemService;
        this.auditService = auditService;
    }

    public TradeProcessingResponse process(TradeRequest request) {
        String tradeId = request.trade().tradeId();
        if (tradeRepository.findAll().stream().anyMatch(t -> tradeId.equals(t.get("tradeId")))) {
            throw new org.springframework.web.server.ResponseStatusException(
                    org.springframework.http.HttpStatus.CONFLICT, "Trade ID already exists.");
        }
        Trade trade = mapTrade(request);
        List<String> structuralIssues = validationService.validateBusinessFields(request);

        if (!structuralIssues.isEmpty()) {
            trade.setStatus(TradeStatus.EXCEPTION);
            tradeRepository.save(trade);
            TradeException exception = exceptionService.create(tradeId, structuralIssues);
            workItemService.createFor(exception);
            auditService.record(tradeId, "EXCEPTION_CREATED", exception.getDescription());
            return new TradeProcessingResponse(tradeId, TradeStatus.EXCEPTION, null,
                    exception.getExceptionId(), "Trade failed validation and an exception was created.");
        }

        EnrichmentService.EnrichmentResult enrichment = enrichmentService.enrich(request);
        trade.setEnrichmentNotes(enrichment.issues());
        trade.setStatus(enrichment.successful() ? TradeStatus.ENRICHED : TradeStatus.EXCEPTION);

        StpValidationService.StpResult stp = stpValidationService.validate(request, enrichment);
        if (!stp.approved()) {
            trade.setStatus(TradeStatus.EXCEPTION);
            trade.setUpdatedAt(Instant.now());
            tradeRepository.save(trade);
            TradeException exception = exceptionService.create(tradeId, stp.reasons());
            workItemService.createFor(exception);
            auditService.record(tradeId, "EXCEPTION_CREATED", exception.getDescription());
            return new TradeProcessingResponse(tradeId, TradeStatus.EXCEPTION, null,
                    exception.getExceptionId(), "Trade did not qualify for STP.");
        }

        trade.setStatus(TradeStatus.STP_APPROVED);
        trade.setUpdatedAt(Instant.now());
        tradeRepository.save(trade);
        auditService.record(tradeId, "STP_APPROVED", "Trade passed validation, enrichment and STP rules.");

        Confirmation confirmation = confirmationService.generate(trade, enrichment.templateId());
        trade.setStatus(TradeStatus.CONFIRMED);
        trade.setUpdatedAt(Instant.now());
        tradeRepository.save(trade);
        auditService.record(tradeId, "CONFIRMATION_GENERATED", confirmation.getConfirmationId());

        return new TradeProcessingResponse(tradeId, TradeStatus.CONFIRMED,
                confirmation.getConfirmationId(), null, "Confirmation generated successfully.");
    }

    private Trade mapTrade(TradeRequest request) {
        Trade trade = new Trade();
        trade.setId(request.trade().tradeId());
        trade.setTradeId(request.trade().tradeId());
        trade.setMessageId(request.messageHeader().messageId());
        trade.setCorrelationId(request.messageHeader().correlationId());
        trade.setSchemaVersion(request.messageHeader().schemaVersion());
        trade.setSourceSystemTradeId(request.trade().sourceSystemTradeId());
        trade.setProductType(request.trade().productType());
        trade.setTradeDetails(request.trade());
        trade.setStatus(TradeStatus.RECEIVED);
        trade.setReceivedAt(Instant.now());
        trade.setUpdatedAt(Instant.now());
        return trade;
    }
}
