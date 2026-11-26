package com.barclays.trade;

import com.barclays.trade.model.Confirmation;
import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.ConfirmationRepository;
import com.barclays.trade.repository.TradeRepository;
import com.barclays.trade.service.ConfirmationDocumentService;
import org.apache.pdfbox.Loader;
import org.apache.pdfbox.text.PDFTextStripper;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class ConfirmationCanonicalPdfTests {
    @Test void kafkaConfirmationPdfUsesExactImmutableContractSnapshotRatherThanDoubleProjection() throws Exception {
        var confirmations = mock(ConfirmationRepository.class);
        var trades = mock(TradeRepository.class);
        var confirmation = new Confirmation();
        confirmation.setConfirmationId("CNF-TRD-1-1"); confirmation.setTradeId("TRD-1");
        confirmation.setTradeVersion(1); confirmation.setTemplateId("TPL-1"); confirmation.setStatus("GENERATED");
        confirmation.setContractTermsSnapshot(new com.capstone.events.model.TradeMessage.Trade("TRD-1", 1,
                "SRC", "FX_OPTION", LocalDate.parse("2026-11-13"), LocalDate.parse("2026-11-14"),
                LocalDate.parse("2027-11-14"), List.of(),
                new com.capstone.events.model.TradeMessage.Economics(new BigDecimal("12345678901234567890.123456789"),
                        "USD", "BUY", "CALL", new BigDecimal("1.000000000000000001"), "EUR/USD", null, null), null));
        when(confirmations.findById("CNF-TRD-1-1")).thenReturn(confirmation);
        var trade = new Trade(); trade.setTradeId("TRD-1"); trade.setProductType("FX_OPTION");
        trade.setTradeDetails(new com.barclays.trade.dto.request.TradeRequest.TradePayload("TRD-1", "SRC", "FX_OPTION",
                LocalDate.parse("2026-11-13"), LocalDate.parse("2026-11-14"), LocalDate.parse("2027-11-14"),
                List.of(), new com.barclays.trade.dto.request.TradeRequest.Economics(1.0, "USD", "BUY", "CALL",
                1.0, "EUR/USD", null, null), null));
        when(trades.findById("TRD-1")).thenReturn(trade);

        byte[] bytes = new ConfirmationDocumentService(confirmations, trades).download("CNF-TRD-1-1");
        try (var pdf = Loader.loadPDF(bytes)) {
            String text = new PDFTextStripper().getText(pdf);
            assertThat(text).contains("12345678901234567890.123456789", "1.000000000000000001", "Trade version");
            assertThat(text).doesNotContain("1.00 USD");
        }
        verifyNoInteractionsAfterRead(trades, confirmations);
    }

    private static void verifyNoInteractionsAfterRead(TradeRepository trades, ConfirmationRepository confirmations) {
        verify(trades, never()).save(any());
        verify(confirmations, never()).save(any());
    }
}
