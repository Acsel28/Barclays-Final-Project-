package com.barclays.trade;

import com.barclays.trade.controller.ConfirmationController;
import com.barclays.trade.dto.request.TradeRequest;
import com.barclays.trade.exception.GlobalExceptionHandler;
import com.barclays.trade.model.Confirmation;
import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.ConfirmationRepository;
import com.barclays.trade.repository.TradeRepository;
import com.barclays.trade.service.ConfirmationDocumentService;
import org.apache.pdfbox.Loader;
import org.apache.pdfbox.rendering.PDFRenderer;
import org.apache.pdfbox.text.PDFTextStripper;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.server.ResponseStatusException;
import javax.imageio.ImageIO;
import java.nio.file.*;
import java.time.*;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class ConfirmationDocumentTests {
    final ConfirmationRepository confirmations = mock(ConfirmationRepository.class);
    final TradeRepository trades = mock(TradeRepository.class);
    final ConfirmationDocumentService documents = new ConfirmationDocumentService(confirmations, trades);

    Confirmation fixture() {
        var confirmation = new Confirmation();
        confirmation.setConfirmationId("CNF-PDF-TEST");
        confirmation.setTradeId("TRD-PDF-TEST");
        confirmation.setTemplateId("FX_OPTION_STANDARD");
        confirmation.setStatus("GENERATED");
        confirmation.setGeneratedAt(Instant.parse("2026-11-02T08:00:00Z"));
        confirmation.setContent("SIMULATED CONFIRMATION");
        when(confirmations.findById("CNF-PDF-TEST")).thenReturn(confirmation);
        var trade = new Trade();
        trade.setTradeId("TRD-PDF-TEST");
        trade.setSourceSystemTradeId("SOURCE-PDF-123");
        trade.setCorrelationId("CORRELATION-PDF-123");
        trade.setProductType("FX_OPTION");
        trade.setTradeDetails(new TradeRequest.TradePayload(
                trade.getTradeId(), trade.getSourceSystemTradeId(), "FX_OPTION",
                LocalDate.parse("2026-11-02"), LocalDate.parse("2026-11-03"), LocalDate.parse("2027-11-03"),
                List.of(new TradeRequest.Party("BANK", "BARCLAYS"),
                        new TradeRequest.Party("COUNTERPARTY", "PTY-CP-101")),
                new TradeRequest.Economics(1250000.0, "USD", "BUY", "CALL", 1.125,
                        "EUR/USD", 12500.0, "USD"),
                new TradeRequest.NonEconomicTerms("UK", "ELECTRONIC", "FX_OPTION_STANDARD")));
        when(trades.findById("TRD-PDF-TEST")).thenReturn(trade);
        return confirmation;
    }

    @Test void pdfOpensRendersAndContainsActualTradeData() throws Exception {
        fixture();
        byte[] bytes = documents.download("CNF-PDF-TEST");
        var folder = Path.of("target", "confirmation-download-test");
        Files.createDirectories(folder);
        Files.write(folder.resolve("confirmation-CNF-PDF-TEST.pdf"), bytes);
        try (var pdf = Loader.loadPDF(bytes)) {
            String text = new PDFTextStripper().getText(pdf);
            for (String expected : List.of("CNF-PDF-TEST", "TRD-PDF-TEST", "SOURCE-PDF-123",
                    "FX_OPTION_STANDARD", "GENERATED", "2026-11-02T08:00:00Z",
                    "BARCLAYS", "PTY-CP-101", "2026-11-03", "2027-11-03",
                    "1,250,000.00 USD", "BUY", "CALL", "1.125", "EUR/USD", "12,500.00 USD",
                    "UK", "ELECTRONIC", "SIMULATED CONFIRMATION")) {
                assertTrue(text.contains(expected), "Missing PDF value: " + expected);
            }
            assertTrue(pdf.getNumberOfPages() >= 1);
            var renderer = new PDFRenderer(pdf);
            for (int page = 0; page < pdf.getNumberOfPages(); page++) {
                var image = renderer.renderImageWithDPI(page, 100);
                assertTrue(image.getWidth() > 500);
                ImageIO.write(image, "png", folder.resolve("page-" + (page + 1) + ".png").toFile());
            }
        }
        verify(confirmations, never()).save(any());
        verify(trades, never()).save(any());
    }

    @Test void paperAppendsAcceptanceButElectronicKeepsOriginalDocument() throws Exception {
        fixture();
        try (var electronic = Loader.loadPDF(documents.download("CNF-PDF-TEST"))) {
            assertFalse(new PDFTextStripper().getText(electronic).contains("Confirmation and Acceptance"));
        }
        Trade trade = trades.findById("TRD-PDF-TEST");
        var old = trade.getTradeDetails();
        trade.setTradeDetails(new TradeRequest.TradePayload(old.tradeId(), old.sourceSystemTradeId(), old.productType(),
                old.tradeDate(), old.effectiveDate(), old.maturityDate(), old.parties(), old.economics(),
                new TradeRequest.NonEconomicTerms("UK", "PAPER", old.nonEconomicTerms().templateHint())));
        try (var paper = Loader.loadPDF(documents.download("CNF-PDF-TEST"))) {
            String text = new PDFTextStripper().getText(paper);
            assertTrue(text.contains("Confirmation and Acceptance"));
            assertTrue(text.contains("For Barclays")); assertTrue(text.contains("For the Counterparty"));
            assertTrue(text.contains("PTY-CP-101")); assertTrue(text.contains("ISDA-inspired academic simulation"));
            assertTrue(text.contains("Signature")); assertTrue(text.contains("Name")); assertTrue(text.contains("Date"));
            assertTrue(text.indexOf("Confirmation and Acceptance") > text.indexOf("SIMULATED CONFIRMATION"));
            assertTrue(paper.getNumberOfPages() >= 2);
            for (int page = 0; page < paper.getNumberOfPages(); page++) assertNotNull(new PDFRenderer(paper).renderImage(page));
        }
        verify(confirmations, never()).save(any()); verify(trades, never()).save(any());
    }

    @Test void historicalConfirmationMethodUsesSnapshotInsteadOfAmendedTrade() throws Exception {
        var confirmation = fixture();
        var old = trades.findById("TRD-PDF-TEST").getTradeDetails();
        for (String method : List.of("PAPER", "ELECTRONIC")) {
            confirmation.setContractTermsSnapshot(new com.capstone.events.model.TradeMessage.Trade(old.tradeId(), 1,
                    old.sourceSystemTradeId(), old.productType(), old.tradeDate(), old.effectiveDate(), old.maturityDate(),
                    List.of(new com.capstone.events.model.TradeMessage.Party("COUNTERPARTY", "SNAPSHOT-PARTY")), null,
                    new com.capstone.events.model.TradeMessage.NonEconomicTerms("UK", method, "FX_OPTION_STANDARD")));
            try (var pdf = Loader.loadPDF(documents.download("CNF-PDF-TEST"))) {
                String text = new PDFTextStripper().getText(pdf);
                assertEquals("PAPER".equals(method), text.contains("Confirmation and Acceptance"));
                assertTrue(text.contains("SNAPSHOT-PARTY"));
            }
        }
    }

    @Test void wrapsLongValuesAndPaginatesWithoutLosingEndOfContent() throws Exception {
        var confirmation = fixture();
        confirmation.setContent(("Long stored confirmation note with reference " + "X".repeat(120) + (char) 10).repeat(80) + "END-OF-CONFIRMATION");
        try (var pdf = Loader.loadPDF(documents.download("CNF-PDF-TEST"))) {
            assertTrue(pdf.getNumberOfPages() > 2);
            assertTrue(new PDFTextStripper().getText(pdf).contains("END-OF-CONFIRMATION"));
            var renderer = new PDFRenderer(pdf);
            for (int page = 0; page < pdf.getNumberOfPages(); page++) assertNotNull(renderer.renderImage(page));
        }
    }

    @Test void missingConfirmationDoesNotFabricatePdf() {
        var error = assertThrows(ResponseStatusException.class, () -> documents.download("absent"));
        assertEquals(404, error.getStatusCode().value());
        verifyNoInteractions(trades);
    }

    @Test void missingRelatedTradeDoesNotFabricateEconomics() {
        fixture();
        when(trades.findById("TRD-PDF-TEST")).thenReturn(null);
        assertEquals(404, assertThrows(ResponseStatusException.class,
                () -> documents.download("CNF-PDF-TEST")).getStatusCode().value());
    }

    @Test void downloadEndpointReturnsPdfAttachmentAndExistingReadApiStillWorks() throws Exception {
        var confirmation = fixture();
        var mvc = MockMvcBuilders.standaloneSetup(new ConfirmationController(confirmations, documents))
                .setControllerAdvice(new GlobalExceptionHandler()).build();
        var result = mvc.perform(get("/api/v1/confirmations/CNF-PDF-TEST/document"))
                .andExpect(status().isOk()).andExpect(content().contentType(MediaType.APPLICATION_PDF))
                .andExpect(header().string("Content-Disposition", "attachment; filename=" + (char) 34 + "confirmation-CNF-PDF-TEST.pdf" + (char) 34))
                .andExpect(header().string("Cache-Control", "no-store")).andReturn();
        try (var pdf = Loader.loadPDF(result.getResponse().getContentAsByteArray())) {
            assertTrue(new PDFTextStripper().getText(pdf).contains(confirmation.getTradeId()));
        }
        mvc.perform(get("/api/v1/confirmations/CNF-PDF-TEST"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.data.confirmationId").value("CNF-PDF-TEST"));
        mvc.perform(get("/api/v1/confirmations/absent/document"))
                .andExpect(status().isNotFound()).andExpect(jsonPath("$.message").value("Confirmation not found."));
    }
}
