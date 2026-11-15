//package com.capstone.events;
//
//import com.capstone.events.model.MessageHeader;
//import com.capstone.events.model.TradeMessage;
//import com.capstone.events.model.TradeMessage.Economics;
//import com.capstone.events.model.TradeMessage.NonEconomicTerms;
//import com.capstone.events.model.TradeMessage.Party;
//import com.capstone.events.model.TradeMessage.Trade;
//import com.fasterxml.jackson.databind.ObjectMapper;
//import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
//import org.junit.jupiter.api.Test;
//
//import java.math.BigDecimal;
//import java.time.Instant;
//import java.time.LocalDate;
//import java.util.List;
//
//import static org.assertj.core.api.Assertions.assertThat;
//
//class TradeMessageSerializationTest {
//
//    @Test
//    void roundTripMatchesContractExample() throws Exception {
//        var mapper = new ObjectMapper().registerModule(new JavaTimeModule());
//
//        var header = new MessageHeader(
//                "MSG-000123", "CORR-10123", EventType.NEW_TRADE,
//                "capstone-fpml-json-1.0", Instant.parse("2026-01-15T10:30:00Z"));
//
//        var trade = new Trade(
//                "TRD-10123", 1, "SRC-77881", "FX_OPTION",
//                LocalDate.parse("2026-01-15"),
//                LocalDate.parse("2026-01-17"),
//                LocalDate.parse("2026-04-17"),
//                List.of(new Party("BANK", "PTY-BANK-001"),
//                        new Party("COUNTERPARTY", "PTY-CP-101")),
//                new Economics(new BigDecimal("1000000"), "USD", "BUY", "CALL",
//                        new BigDecimal("1.085"), "EUR/USD",
//                        new BigDecimal("12000"), "USD"),
//                new NonEconomicTerms("GENERIC", "ELECTRONIC", "FX_OPTION_STANDARD"));
//
//        String json = mapper.writeValueAsString(new TradeMessage(header, trade));
//        assertThat(json).contains("\"messageId\":\"MSG-000123\"");
//        assertThat(json).contains("\"productType\":\"FX_OPTION\"");
//        assertThat(json).contains("\"version\":1");
//        assertThat(json).doesNotContain("tradeVersion");
//        assertThat(json).contains("\"eventType\":\"NEW_TRADE\"");
//
//        var back = mapper.readValue(json, TradeMessage.class);
//        assertThat(back).isEqualTo(new TradeMessage(header, trade));
//    }
//}
