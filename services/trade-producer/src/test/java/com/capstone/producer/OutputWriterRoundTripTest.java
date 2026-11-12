package com.capstone.producer;

import com.capstone.producer.generator.GeneratedRecord;
import com.capstone.producer.generator.TradeGenerator;
import com.capstone.producer.io.OutputWriter;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class OutputWriterRoundTripTest {

    @Test
    void jsonlRoundTripsAndCsvIsWellFormed(@TempDir Path tmp) throws Exception {
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
        TradeGenerator gen = new TradeGenerator(mapper);
        OutputWriter writer = new OutputWriter(mapper);

        List<GeneratedRecord> records = gen.generate(100, 42L, null);
        assertThat(records).hasSize(100);
        assertThat(records.stream().anyMatch(r -> r.scenario() == com.capstone.producer.generator.Scenario.MALFORMED)).isTrue();

        Path jsonl = tmp.resolve("trades.jsonl");
        Path csv = tmp.resolve("expected_outcomes.csv");
        writer.writeJsonl(records, jsonl);
        writer.writeExpectedOutcomes(records, csv);

        List<GeneratedRecord> back = writer.readJsonl(jsonl);
        assertThat(back).hasSize(records.size());

        // Malformed records must use messageId as the Kafka key (correction #6)
        back.stream()
                .filter(r -> r.scenario() == com.capstone.producer.generator.Scenario.MALFORMED)
                .forEach(r -> assertThat(r.kafkaKey()).isEqualTo(r.messageId()));

        // CSV header sanity
        String csvText = java.nio.file.Files.readString(csv);
        assertThat(csvText.split("\n")[0])
                .isEqualTo("messageId,tradeId,scenario,expectedOutcome,expectedExceptionCategory,notes");
    }
}
