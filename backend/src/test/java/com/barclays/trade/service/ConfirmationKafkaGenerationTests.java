package com.barclays.trade.service;

import com.barclays.trade.model.Trade;
import com.barclays.trade.repository.ConfirmationRepository;
import com.barclays.trade.repository.TradeRepository;
import com.capstone.events.model.TradeMessage;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class ConfirmationKafkaGenerationTests {
    @Test void kafkaConfirmationUsesDeterministicVersionedIdAndExactContractTerms() {
        var repository = mock(ConfirmationRepository.class);
        var trades = mock(TradeRepository.class);
        when(repository.findOptionalById("CNF-TRD-7-4")).thenReturn(null);
        when(repository.save(any())).thenAnswer(call -> call.getArgument(0));
        var trade = new Trade();
        trade.setTradeId("TRD-7");
        trade.setContractTradeDetails(new TradeMessage.Trade("TRD-7", 4, "SRC", "FX_OPTION",
                LocalDate.parse("2026-11-13"), LocalDate.parse("2026-11-14"), LocalDate.parse("2027-11-14"),
                List.of(), new TradeMessage.Economics(new BigDecimal("1.234567890123456789"), "USD", "BUY", "CALL",
                new BigDecimal("1.000000000000000001"), "EUR/USD", null, null), null));
        when(trades.findById("TRD-7")).thenReturn(trade);
        var service = new ConfirmationService(repository, trades);

        var confirmation = service.generateForKafka(trade, "TPL-4", () -> true);

        assertThat(confirmation.getConfirmationId()).isEqualTo("CNF-TRD-7-4");
        assertThat(confirmation.getTradeVersion()).isEqualTo(4);
        assertThat(confirmation.getFormat()).isEqualTo("HTML");
        assertThat(confirmation.getContractTermsSnapshot()).isEqualTo(trade.getContractTradeDetails());
        assertThat(confirmation.getContent()).contains("1.234567890123456789");
        verify(repository).save(any());
    }
}
