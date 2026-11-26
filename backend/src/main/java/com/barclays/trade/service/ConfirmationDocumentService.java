package com.barclays.trade.service;

import com.barclays.trade.model.Confirmation;
import com.barclays.trade.repository.ConfirmationRepository;
import com.barclays.trade.repository.TradeRepository;
import org.apache.pdfbox.pdmodel.*;
import org.apache.pdfbox.pdmodel.common.PDRectangle;
import org.apache.pdfbox.pdmodel.font.*;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.awt.Color;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.text.NumberFormat;
import java.util.Locale;

/** Read-only export; uses existing documents without changing processing or persistence. */
@Service
public class ConfirmationDocumentService {
    private final ConfirmationRepository confirmations;
    private final TradeRepository trades;

    public ConfirmationDocumentService(ConfirmationRepository confirmations, TradeRepository trades) {
        this.confirmations = confirmations;
        this.trades = trades;
    }

    public byte[] download(String confirmationId) throws IOException {
        Confirmation confirmation = confirmations.findById(confirmationId);
        if (confirmation == null) throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Confirmation not found.");
        var trade = trades.findById(confirmation.getTradeId());
        var contractTerms = confirmation.getContractTermsSnapshot();
        if (trade == null || (contractTerms == null && trade.getTradeDetails() == null)) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Related trade details are unavailable.");
        }
        try (var pdf = new PDDocument(); var output = new ByteArrayOutputStream()) {
            pdf.getDocumentInformation().setTitle("Trade Confirmation - " + confirmationId);
            pdf.getDocumentInformation().setAuthor("Barclays Trade Operations");
            try (var layout = new Layout(pdf)) {
                layout.section("Confirmation Reference");
                layout.row("Confirmation ID", confirmation.getConfirmationId());
                layout.row("Trade ID", confirmation.getTradeId());
                layout.row("Source trade ID", contractTerms == null ? trade.getSourceSystemTradeId() : contractTerms.sourceSystemTradeId());
                layout.row("Template", confirmation.getTemplateId());
                layout.row("Confirmation status", confirmation.getStatus());
                layout.row("Generated at (UTC)", confirmation.getGeneratedAt());

                if (contractTerms != null) renderContractTerms(layout, trade, confirmation, contractTerms);
                else renderLegacyTerms(layout, trade);
                if (confirmation.getContent() != null && !confirmation.getContent().isBlank()) {
                    layout.section("Stored Confirmation Text");
                    layout.paragraph(confirmation.getContent());
                }
                var nonEconomic = contractTerms != null ? contractTerms.nonEconomicTerms() : null;
                String method = contractTerms != null ? (nonEconomic == null ? null : nonEconomic.confirmationMethod())
                        : (trade.getTradeDetails().nonEconomicTerms() == null ? null
                        : trade.getTradeDetails().nonEconomicTerms().confirmationMethod());
                if (method != null && "PAPER".equalsIgnoreCase(method.trim())) {
                    layout.newPage(); // Append acceptance without moving or restyling the existing document.
                    layout.section("Confirmation and Acceptance");
                    layout.paragraph("The undersigned acknowledge and accept the transaction terms set out in the document. "
                            + "Please review the stated economic and non-economic terms before signing. "
                            + "This acceptance relates only to the terms recorded above; it does not introduce additional economic terms.");
                    layout.paragraph("ISDA-inspired academic simulation only. No executed ISDA agreement or legal enforceability is asserted.");
                    layout.section("For Barclays");
                    layout.row("Signature", "________________________________");
                    layout.row("Name", "________________________________");
                    layout.row("Date", "________________________________");
                    layout.section("For the Counterparty");
                    var parties = contractTerms != null ? contractTerms.parties() : null;
                    String counterparty = parties != null ? parties.stream()
                            .filter(party -> "COUNTERPARTY".equalsIgnoreCase(party.partyRole()))
                            .map(com.capstone.events.model.TradeMessage.Party::partyId).filter(java.util.Objects::nonNull).findFirst().orElse(null)
                            : contractTerms == null && trade.getTradeDetails().parties() != null
                            ? trade.getTradeDetails().parties().stream().filter(party -> "COUNTERPARTY".equalsIgnoreCase(party.partyRole()))
                            .map(com.barclays.trade.dto.request.TradeRequest.Party::partyId).filter(java.util.Objects::nonNull).findFirst().orElse(null) : null;
                    layout.row("Counterparty ID", counterparty);
                    layout.row("Signature", "________________________________");
                    layout.row("Name", "________________________________");
                    layout.row("Date", "________________________________");
                }
            }
            pdf.save(output);
            return output.toByteArray();
        }
    }

    private static String amount(Double amount, String currency) {
        if (amount == null) return null;
        var format = NumberFormat.getNumberInstance(Locale.UK);
        format.setMinimumFractionDigits(2);
        format.setMaximumFractionDigits(8);
        return format.format(amount) + (currency == null ? "" : " " + currency);
    }

    private static void renderContractTerms(Layout layout, com.barclays.trade.model.Trade trade,
                                            Confirmation confirmation,
                                            com.capstone.events.model.TradeMessage.Trade terms) throws IOException {
        layout.section("Parties");
        if (terms.parties() == null || terms.parties().isEmpty()) layout.row("Parties", null);
        else for (var party : terms.parties()) layout.row(party.partyRole(), party.partyId());
        layout.section("Transaction Details");
        layout.row("Product type", terms.productType());
        layout.row("Trade date", terms.tradeDate());
        layout.row("Effective date", terms.effectiveDate());
        layout.row("Maturity date", terms.maturityDate());
        layout.row("Trade version", confirmation.getTradeVersion());
        layout.row("Correlation ID", trade.getCorrelationId());
        layout.section("Economic Terms");
        var economics = terms.economics();
        if (economics == null) layout.row("Economic terms", null);
        else {
            layout.row("Notional amount", amount(economics.notionalAmount(), economics.notionalCurrency()));
            layout.row("Direction", economics.buySell());
            layout.row("Option type", economics.optionType());
            layout.row("Strike", economics.strike() == null ? null : economics.strike().toPlainString());
            layout.row("Underlier", economics.underlier());
            layout.row("Premium", amount(economics.premiumAmount(), economics.premiumCurrency()));
        }
        layout.section("Non-Economic Terms");
        var nonEconomic = terms.nonEconomicTerms();
        if (nonEconomic == null) layout.row("Non-economic terms", null);
        else {
            layout.row("Jurisdiction", nonEconomic.jurisdiction());
            layout.row("Confirmation method", nonEconomic.confirmationMethod());
            layout.row("Template hint", nonEconomic.templateHint());
        }
    }

    private static void renderLegacyTerms(Layout layout, com.barclays.trade.model.Trade trade) throws IOException {
        var details = trade.getTradeDetails();
        layout.section("Parties");
        if (details.parties() == null || details.parties().isEmpty()) layout.row("Parties", null);
        else for (var party : details.parties()) layout.row(party.partyRole(), party.partyId());
        layout.section("Transaction Details");
        layout.row("Product type", trade.getProductType());
        layout.row("Trade date", details.tradeDate());
        layout.row("Effective date", details.effectiveDate());
        layout.row("Maturity date", details.maturityDate());
        layout.row("Correlation ID", trade.getCorrelationId());
        layout.section("Economic Terms");
        var economics = details.economics();
        if (economics == null) layout.row("Economic terms", null);
        else {
            layout.row("Notional amount", amount(economics.notionalAmount(), economics.notionalCurrency()));
            layout.row("Direction", economics.buySell());
            layout.row("Option type", economics.optionType());
            layout.row("Strike", economics.strike() == null ? null : BigDecimal.valueOf(economics.strike()).toPlainString());
            layout.row("Underlier", economics.underlier());
            layout.row("Premium", amount(economics.premiumAmount(), economics.premiumCurrency()));
        }
        layout.section("Non-Economic Terms");
        var terms = details.nonEconomicTerms();
        if (terms == null) layout.row("Non-economic terms", null);
        else {
            layout.row("Jurisdiction", terms.jurisdiction());
            layout.row("Confirmation method", terms.confirmationMethod());
            layout.row("Template hint", terms.templateHint());
        }
    }

    private static String amount(BigDecimal amount, String currency) {
        if (amount == null) return null;
        return amount.toPlainString() + (currency == null ? "" : " " + currency);
    }

    /** A4 layout with wrapped rows, section bands, continuation pages and page numbers. */
    private static final class Layout implements AutoCloseable {
        private static final float LEFT = 48, RIGHT = 547, VALUE_X = 218;
        private static final Color BLUE = new Color(30, 77, 120);
        private final PDDocument document;
        private final PDFont regular = new PDType1Font(Standard14Fonts.FontName.HELVETICA);
        private final PDFont bold = new PDType1Font(Standard14Fonts.FontName.HELVETICA_BOLD);
        private PDPageContentStream stream;
        private float y;

        Layout(PDDocument document) throws IOException {
            this.document = document;
            newPage();
        }

        private void newPage() throws IOException {
            if (stream != null) stream.close();
            var page = new PDPage(PDRectangle.A4);
            document.addPage(page);
            stream = new PDPageContentStream(document, page);
            stream.setNonStrokingColor(BLUE);
            stream.addRect(0, 750, PDRectangle.A4.getWidth(), 92);
            stream.fill();
            text("BARCLAYS", LEFT, 808, bold, 20, Color.WHITE);
            text("TRADE CONFIRMATION", LEFT, 780, regular, 12, Color.WHITE);
            text("Internal operations document | Data as stored at export", LEFT, 32, regular, 8, BLUE);
            text("Page " + document.getNumberOfPages(), 505, 32, regular, 8, BLUE);
            y = 725;
        }

        private void space(float height) throws IOException {
            if (y - height < 60) newPage();
        }

        void section(String title) throws IOException {
            space(54);
            y -= 6;
            stream.setNonStrokingColor(new Color(233, 242, 249));
            stream.addRect(LEFT, y - 8, RIGHT - LEFT, 23);
            stream.fill();
            text(title, LEFT + 8, y, bold, 11, BLUE);
            y -= 26;
        }

        void row(String label, Object value) throws IOException {
            space(18);
            text(label == null ? "Party" : label, LEFT + 8, y, bold, 9, BLUE);
            wrapped(value == null || value.toString().isBlank() ? "Not provided" : value.toString(),
                    VALUE_X, RIGHT - VALUE_X - 8);
            y -= 3;
        }

        void paragraph(String value) throws IOException {
            wrapped(value, LEFT + 8, RIGHT - LEFT - 16);
            y -= 3;
        }

        private void wrapped(String value, float x, float width) throws IOException {
            for (String paragraph : value.lines().toList()) {
                String line = "";
                // Character-based wrapping also handles long unbroken identifiers safely.
                for (int offset = 0; offset < paragraph.length();) {
                    int cp = paragraph.codePointAt(offset);
                    offset += Character.charCount(cp);
                    String next = new String(Character.toChars(cp));
                    try { regular.encode(next); }
                    catch (IllegalArgumentException unsupported) {
                        throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,
                                "Confirmation contains characters unsupported by the PDF font.");
                    }
                    if (!line.isEmpty() && regular.getStringWidth(line + next) / 1000 * 10 > width) {
                        space(14);
                        text(line, x, y, regular, 10, Color.DARK_GRAY);
                        y -= 14;
                        line = "";
                    }
                    line += next;
                }
                space(14);
                text(line, x, y, regular, 10, Color.DARK_GRAY);
                y -= 14;
            }
        }

        private void text(String value, float x, float baseline, PDFont font, float size, Color color) throws IOException {
            stream.beginText();
            stream.setFont(font, size);
            stream.setNonStrokingColor(color);
            stream.newLineAtOffset(x, baseline);
            stream.showText(value);
            stream.endText();
        }

        @Override public void close() throws IOException {
            if (stream != null) stream.close();
        }
    }
}
