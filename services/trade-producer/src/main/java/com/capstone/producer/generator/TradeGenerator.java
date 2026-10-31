package com.capstone.producer.generator;

import com.capstone.events.EventType;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;

/**
 * Deterministic generator given a seed. Emits the scenario mix from Phase 3 §6.
 *
 * DUPLICATE handling: 95% of records are generated normally; 5% clone an earlier
 * VALID record (same messageId + same payload). For single-scenario `--scenario=DUPLICATE`
 * the mix becomes 50% unique + 50% duplicates of those.
 */
@Component
public class TradeGenerator {

    private final ObjectMapper mapper;

    public TradeGenerator(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public List<GeneratedRecord> generate(int count, long seed, String singleScenario) {
        Random rng = new Random(seed);
        Scenario explicit = singleScenario == null ? null : Scenario.valueOf(singleScenario.toUpperCase());

        if (explicit == Scenario.DUPLICATE) {
            return generateDuplicateOnly(count, rng);
        }

        int nonDupCount = explicit == null ? (int) Math.round(count * 0.95) : count;
        int dupCount = count - nonDupCount;

        ScenarioMix mix = new ScenarioMix();
        List<GeneratedRecord> out = new ArrayList<>(count);
        List<GeneratedRecord> validPool = new ArrayList<>();

        for (int i = 0; i < nonDupCount; i++) {
            Scenario s = explicit != null ? explicit : mix.pick(rng);
            GeneratedRecord r = generateOne(s, rng, i);
            out.add(r);
            if (s == Scenario.VALID) validPool.add(r);
        }

        for (int i = 0; i < dupCount; i++) {
            GeneratedRecord orig = validPool.isEmpty()
                    ? out.get(rng.nextInt(out.size()))
                    : validPool.get(rng.nextInt(validPool.size()));
            out.add(new GeneratedRecord(
                    orig.tradeId(), orig.messageId(), orig.correlationId(),
                    orig.eventType(), orig.createdTimestamp(), orig.payloadJson(),
                    orig.simulateTimeout(), Scenario.DUPLICATE));
        }

        Collections.shuffle(out, rng);
        return out;
    }

    private List<GeneratedRecord> generateDuplicateOnly(int count, Random rng) {
        int uniques = count / 2;
        List<GeneratedRecord> uniquesOut = new ArrayList<>(uniques);
        for (int i = 0; i < uniques; i++) {
            uniquesOut.add(generateOne(Scenario.VALID, rng, i));
        }
        List<GeneratedRecord> out = new ArrayList<>(count);
        out.addAll(uniquesOut);
        for (int i = 0; i < count - uniques; i++) {
            GeneratedRecord orig = uniquesOut.get(i % uniquesOut.size());
            out.add(new GeneratedRecord(
                    orig.tradeId(), orig.messageId(), orig.correlationId(),
                    orig.eventType(), orig.createdTimestamp(), orig.payloadJson(),
                    orig.simulateTimeout(), Scenario.DUPLICATE));
        }
        return out;
    }

    private GeneratedRecord generateOne(Scenario s, Random rng, int seq) {
        String tradeId = String.format("TRD-%06d", 10000 + seq);
        String messageId = String.format("MSG-%06d", seq + 1);
        String correlationId = String.format("CORR-%05d", 10000 + seq);
        Instant createdTs = Instant.now();
        EventType eventType = EventType.NEW_TRADE;

        if (s == Scenario.DELAYED) createdTs = createdTs.minus(2, ChronoUnit.DAYS);
        if (s == Scenario.OUT_OF_ORDER_AMEND) eventType = EventType.AMEND;

        String baseJson = buildBaseJson(tradeId, messageId, correlationId, createdTs, eventType, rng);
        String payload = mutate(baseJson, s, rng);
        boolean simulateTimeout = (s == Scenario.SIMULATE_TIMEOUT);

        return new GeneratedRecord(tradeId, messageId, correlationId,
                eventType, createdTs, payload, simulateTimeout, s);
    }

    /** Builds a fully valid FX Option trade in FpML-inspired JSON per contract §4.1. */
    private String buildBaseJson(String tradeId, String messageId, String correlationId,
                                 Instant createdTs, EventType eventType, Random rng) {
        ObjectNode root = mapper.createObjectNode();

        ObjectNode mh = root.putObject("messageHeader");
        mh.put("messageId", messageId);
        mh.put("correlationId", correlationId);
        mh.put("eventType", eventType.name());
        mh.put("schemaVersion", "capstone-fpml-json-1.0");
        mh.put("createdTimestamp", createdTs.toString());

        ObjectNode trade = root.putObject("trade");
        trade.put("tradeId", tradeId);
        trade.put("version", eventType == EventType.AMEND ? 2 : 1);
        trade.put("sourceSystemTradeId", "SRC-" + (70000 + rng.nextInt(10000)));
        trade.put("productType", "FX_OPTION");
        trade.put("tradeDate", LocalDate.now().toString());
        trade.put("effectiveDate", LocalDate.now().plusDays(2).toString());
        trade.put("maturityDate", LocalDate.now().plusMonths(3).toString());

        ArrayNode parties = trade.putArray("parties");
        parties.addObject().put("partyRole", "BANK").put("partyId", "PTY-BANK-001");
        parties.addObject().put("partyRole", "COUNTERPARTY").put("partyId", "PTY-CP-" + (100 + rng.nextInt(5)));

        ObjectNode econ = trade.putObject("economics");
        econ.put("notionalAmount", 1_000_000);
        econ.put("notionalCurrency", "USD");
        econ.put("buySell", "BUY");
        econ.put("optionType", "CALL");
        econ.put("strike", 1.085);
        econ.put("underlier", "EUR/USD");
        econ.put("premiumAmount", 12_000);
        econ.put("premiumCurrency", "USD");

        ObjectNode net = trade.putObject("nonEconomicTerms");
        net.put("jurisdiction", "GENERIC");
        net.put("confirmationMethod", "ELECTRONIC");
        net.put("templateHint", "FX_OPTION_STANDARD");

        try {
            return mapper.writeValueAsString(root);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Applies the scenario mutation to a valid JSON. Uses Jackson ObjectNode so
     * we can edit nested fields without record builder boilerplate.
     */
    private String mutate(String baseJson, Scenario s, Random rng) {
        if (s == Scenario.VALID) return baseJson;

        try {
            ObjectNode root = (ObjectNode) mapper.readTree(baseJson);
            JsonNode trade = root.path("trade");

            switch (s) {
                case MISSING_ECONOMIC -> {
                    String[] choices = { "strike", "notionalAmount", "premiumAmount" };
                    ((ObjectNode) trade.path("economics")).remove(choices[rng.nextInt(choices.length)]);
                }
                case UNKNOWN_REFERENCE -> {
                    ArrayNode parties = (ArrayNode) trade.path("parties");
                    for (int i = 0; i < parties.size(); i++) {
                        if ("COUNTERPARTY".equals(parties.get(i).path("partyRole").asText())) {
                            ((ObjectNode) parties.get(i)).put("partyId", "PTY-CP-UNKNOWN-999");
                        }
                    }
                }
                case NO_TEMPLATE ->
                        ((ObjectNode) trade.path("nonEconomicTerms")).put("templateHint", "NONEXISTENT_TEMPLATE");
                case INELIGIBLE ->
                        ((ObjectNode) trade.path("nonEconomicTerms")).put("jurisdiction", "RESTRICTED");
                case ECONOMIC_DISCREPANCY ->
                        // out-of-plausible-range strike. M3's rule must catch it.
                        ((ObjectNode) trade.path("economics")).put("strike", 99.99);
                case SIMULATE_TIMEOUT -> { /* payload unchanged; header carries the flag */ }
                case DELAYED -> { /* createdTimestamp already backdated */ }
                case OUT_OF_ORDER_AMEND -> { /* eventType already AMEND */ }
                case MALFORMED -> {
                    String full = mapper.writeValueAsString(root);
                    int keep = Math.max(30, full.length() / 2 + rng.nextInt(Math.max(1, full.length() / 4)));
                    return full.substring(0, keep);
                }
                default -> { }
            }
            return mapper.writeValueAsString(root);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
