package com.barclays.trade.service;

import com.barclays.trade.repository.ReferenceDataRepository;
import com.barclays.trade.dto.request.TradeRequest;
import com.capstone.events.model.TradeMessage;
import org.junit.jupiter.api.Test;
import org.springframework.web.client.ResourceAccessException;
import java.util.List;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class EnrichmentServiceTests {
    private final ReferenceDataRepository references = mock(ReferenceDataRepository.class);
    private final EnrichmentService service = new EnrichmentService(references);
    private final java.util.Map<String, ReferenceDataRepository.Reference> snapshot = new java.util.HashMap<>();
    { when(references.findByIds(any(String[].class))).thenAnswer(call -> snapshot); }

    private void enable(String id, String type, String product) {
        var ref = new ReferenceDataRepository.Reference();
        ref.setId(id); ref.setActive(true); ref.setDocumentType(type); ref.setProductType(product);
        snapshot.put(id, ref);
    }

    @Test void dynamicCounterpartyAndTemplateWorkOnBothCompatibleEntryPoints() {
        enable("NEW-CP", "counterparty", null);
        enable("FX_OPTION", "product", "FX_OPTION");
        enable("NEW-TEMPLATE", "confirmation_template", "FX_OPTION");
        var trade = trade("NEW-CP", "NEW-TEMPLATE", "FX_OPTION");
        assertThat(service.enrichContract(trade).successful()).isTrue();
        var request = new TradeRequest(null, new TradeMessageMapper().toLegacyPayload(trade));
        assertThat(service.enrich(request)).isEqualTo(service.enrichContract(trade));
        verify(references, atLeast(3)).findByIds("NEW-CP", "FX_OPTION", "NEW-TEMPLATE"); // No hidden cache or Java ID allowlist.
    }

    @Test void missingDisabledWrongTypeAndWrongProductTemplatesFailEnrichment() {
        enable("CP", "counterparty", null);
        enable("FX_OPTION", "product", "FX_OPTION");
        enable("T", "confirmation_template", "IRS");
        assertThat(service.enrichContract(trade("CP", "T", "FX_OPTION")).issues())
                .contains("No eligible confirmation template found: T");
        snapshot.get("CP").setActive(false);
        assertThat(service.enrichContract(trade("CP", "T", "FX_OPTION")).successful()).isFalse();
        assertThat(service.enrichContract(trade("UNKNOWN", null, "FX_OPTION")).successful()).isFalse();
        enable("IRS", "product", "IRS");
        assertThat(service.enrichContract(trade("CP", "T", "IRS")).issues())
                .contains("Product type is not enabled for MVP: IRS");
    }

    @Test void referenceDatabaseOutageIsRetryableRatherThanBusinessRejection() {
        when(references.findByIds(any(String[].class))).thenThrow(new ResourceAccessException("unavailable"));
        assertThatThrownBy(() -> service.enrichContract(trade("CP", "T", "FX_OPTION")))
                .isInstanceOfSatisfying(TransientIngestionException.class,
                        failure -> assertThat(failure.failedStage()).isEqualTo("ENRICHMENT"));
    }

    private TradeMessage.Trade trade(String party, String template, String product) {
        return new TradeMessage.Trade("T1", 1, "SRC", product, null, null, null,
                List.of(new TradeMessage.Party("COUNTERPARTY", party)), null,
                new TradeMessage.NonEconomicTerms("GENERIC", "ELECTRONIC", template));
    }
}
