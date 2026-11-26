package com.barclays.trade.service;

import com.barclays.trade.dto.request.TradeRequest;
import com.barclays.trade.enums.TradeStatus;
import com.barclays.trade.model.Confirmation;
import com.barclays.trade.repository.TradeRepository;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class TradeServiceRestWorkflowTests {
    @Test
    void processRetainsExistingSynchronousBusinessLifecycle() {
        var trades = mock(TradeRepository.class);
        var validation = mock(ValidationService.class);
        var enrichment = mock(EnrichmentService.class);
        var stp = mock(StpValidationService.class);
        var confirmations = mock(ConfirmationService.class);
        var exceptions = mock(ExceptionService.class);
        var workItems = mock(WorkItemService.class);
        var audit = mock(AuditService.class);
        when(trades.findAll()).thenReturn(List.of());
        when(validation.validateBusinessFields(any())).thenReturn(List.of());
        when(enrichment.enrich(any())).thenReturn(new EnrichmentService.EnrichmentResult(true,
                "PTY-CP-101", "TPL-FX-OPT-001", List.of()));
        when(stp.validate(any(), any())).thenReturn(new StpValidationService.StpResult(true, List.of()));
        var confirmation = new Confirmation();
        confirmation.setConfirmationId("CNF-REST");
        when(confirmations.generate(any(), any())).thenReturn(confirmation);

        var service = new TradeService(trades, validation, enrichment, stp, confirmations,
                exceptions, workItems, audit);
        var response = service.process(validRequest());

        assertThat(response.status()).isEqualTo(TradeStatus.CONFIRMED);
        assertThat(response.confirmationId()).isEqualTo("CNF-REST");
        verify(trades, times(2)).save(any());
        verify(enrichment).enrich(any());
        verify(stp).validate(any(), any());
        verify(confirmations).generate(any(), any());
        verify(audit, times(2)).record(any(), any(), any());
        verifyNoInteractions(exceptions, workItems);
    }

    private static TradeRequest validRequest() {
        var header = new TradeRequest.MessageHeader("MSG-REST", "CORR-REST", "NEW_TRADE",
                "capstone-fpml-json-1.0", Instant.parse("2026-01-15T10:30:00Z"));
        var economics = new TradeRequest.Economics(1000000d, "USD", "BUY", "CALL", 1.085d,
                "EUR/USD", 12000d, "USD");
        var terms = new TradeRequest.NonEconomicTerms("GENERIC", "ELECTRONIC", "FX_OPTION_STANDARD");
        var trade = new TradeRequest.TradePayload("TRD-REST", "SRC-REST", "FX_OPTION",
                LocalDate.parse("2026-01-15"), LocalDate.parse("2026-01-17"), LocalDate.parse("2026-04-17"),
                List.of(new TradeRequest.Party("BANK", "PTY-BANK-001"),
                        new TradeRequest.Party("COUNTERPARTY", "PTY-CP-101")), economics, terms);
        return new TradeRequest(header, trade);
    }
}
