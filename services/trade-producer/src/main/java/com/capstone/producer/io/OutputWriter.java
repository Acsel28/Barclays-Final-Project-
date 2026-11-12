package com.capstone.producer.io;

import com.capstone.events.EventHeaders;
import com.capstone.events.EventType;
import com.capstone.producer.generator.ExpectedOutcome;
import com.capstone.producer.generator.GeneratedRecord;
import com.capstone.producer.generator.Scenario;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.BufferedWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Component
public class OutputWriter {

    private static final Logger log = LoggerFactory.getLogger(OutputWriter.class);
    private final ObjectMapper mapper;

    public OutputWriter(ObjectMapper mapper) { this.mapper = mapper; }

    /**
     * trades.jsonl format — self-sufficient replay envelope:
     *   { "key": "...", "headers": { ... }, "payload": "<json string>", "scenario": "..." }
     */
    public void writeJsonl(List<GeneratedRecord> records, Path file) throws Exception {
        createParent(file);
        try (BufferedWriter w = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) {
            for (GeneratedRecord r : records) {
                Map<String, Object> env = new LinkedHashMap<>();
                env.put("key", r.kafkaKey());
                env.put("headers", headersMap(r));
                env.put("payload", r.payloadJson());
                env.put("scenario", r.scenario().name());
                w.write(mapper.writeValueAsString(env));
                w.write('\n');
            }
        }
        log.info("Wrote {} records to {}", records.size(), file);
    }

    public List<GeneratedRecord> readJsonl(Path file) throws Exception {
        List<GeneratedRecord> out = new ArrayList<>();
        for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
            if (line.isBlank()) continue;
            var env = mapper.readTree(line);
            String payload = env.path("payload").asText();
            var h = env.path("headers");
            String messageId = h.path(EventHeaders.MESSAGE_ID).asText(null);
            String corr = h.path(EventHeaders.CORRELATION_ID).asText(null);
            EventType evt = EventType.valueOf(h.path(EventHeaders.EVENT_TYPE).asText("NEW_TRADE"));
            Instant ts = Instant.parse(h.path(EventHeaders.CREATED_TS).asText(Instant.now().toString()));
            boolean simTo = h.path(EventHeaders.SIMULATE_TIMEOUT).asBoolean(false);
            Scenario sc = Scenario.valueOf(env.path("scenario").asText("VALID"));
            String tradeId = null;
            try { tradeId = mapper.readTree(payload).path("trade").path("tradeId").asText(null); }
            catch (Exception ignored) { /* malformed — no tradeId */ }
            out.add(new GeneratedRecord(tradeId, messageId, corr, evt, ts, payload, simTo, sc));
        }
        return out;
    }

    public void writeExpectedOutcomes(List<GeneratedRecord> records, Path file) throws Exception {
        createParent(file);
        try (BufferedWriter w = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) {
            w.write("messageId,tradeId,scenario,expectedOutcome,expectedExceptionCategory,notes\n");
            for (GeneratedRecord r : records) {
                ExpectedOutcome o = ExpectedOutcome.of(r);
                w.write(csv(o.messageId()) + "," + csv(o.tradeId()) + ","
                        + o.scenario() + "," + csv(o.expectedOutcome()) + ","
                        + csv(o.expectedExceptionCategory()) + "," + csv(o.notes()) + "\n");
            }
        }
        log.info("Wrote {} expected outcomes to {}", records.size(), file);
    }

    private static void createParent(Path file) throws Exception {
        Path parent = file.toAbsolutePath().getParent();
        if (parent != null) Files.createDirectories(parent);
    }

    private Map<String, String> headersMap(GeneratedRecord r) {
        Map<String, String> h = new LinkedHashMap<>();
        h.put(EventHeaders.MESSAGE_ID, r.messageId());
        h.put(EventHeaders.CORRELATION_ID, r.correlationId());
        h.put(EventHeaders.EVENT_TYPE, r.eventType().name());
        h.put(EventHeaders.SCHEMA_VERSION, "capstone-fpml-json-1.0");
        h.put(EventHeaders.CREATED_TS, r.createdTimestamp().toString());
        if (r.simulateTimeout()) h.put(EventHeaders.SIMULATE_TIMEOUT, "true");
        return h;
    }

    private static String csv(String s) {
        if (s == null) return "";
        if (s.contains(",") || s.contains("\"")) return "\"" + s.replace("\"", "\"\"") + "\"";
        return s;
    }
}
