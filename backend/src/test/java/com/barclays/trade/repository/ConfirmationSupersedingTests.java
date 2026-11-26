package com.barclays.trade.repository;

import com.barclays.trade.model.Confirmation;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.client.HttpClientErrorException;
import tools.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class ConfirmationSupersedingTests {
    @Test void successfulNewerVersionSupersedesPriorConfirmationUsingLatestRevisionAfterConflict() {
        var couch = mock(CouchDbRepository.class);
        var mapper = mock(ObjectMapper.class);
        Map<String, Object> firstRow = Map.of("tradeId", "T1", "_rev", "1-old");
        Map<String, Object> latestRow = Map.of("tradeId", "T1", "_rev", "2-new");
        var first = older("1-old");
        var latest = older("2-new");
        when(couch.findAll("confirmations")).thenReturn(List.of(firstRow), List.of(latestRow));
        when(mapper.convertValue(firstRow, Confirmation.class)).thenReturn(first);
        when(mapper.convertValue(latestRow, Confirmation.class)).thenReturn(latest);
        when(couch.save(eq("confirmations"), any(Confirmation.class), eq(Confirmation.class)))
                .thenThrow(new HttpClientErrorException(HttpStatus.CONFLICT)).thenAnswer(call -> call.getArgument(1));

        new ConfirmationRepository(couch, mapper).supersedeOlderKafkaConfirmations("T1", 2, () -> true);

        verify(couch, times(2)).findAll("confirmations");
        verify(couch).save("confirmations", latest, Confirmation.class);
        assertThat(latest.getStatus()).isEqualTo("SUPERSEDED");
        assertThat(latest.getRev()).isEqualTo("2-new");
        assertThat(latest.getContractTermsSnapshot()).isNull();
    }
    private static Confirmation older(String revision) {
        var confirmation = new Confirmation();
        confirmation.setId("CNF-T1-1"); confirmation.setRev(revision);
        confirmation.setTradeId("T1"); confirmation.setTradeVersion(1); confirmation.setStatus("GENERATED");
        return confirmation;
    }
}
