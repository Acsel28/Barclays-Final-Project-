package com.capstone.harness;

import com.capstone.events.EventHeaders;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import com.capstone.events.headers.HeaderBuilder;
import com.capstone.harness.config.HarnessFlags;
import com.capstone.harness.listener.TradeRawListener;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * End-to-end integration test against a real Kafka instance (Testcontainers).
 * Feeds the 500-record canonical dataset produced in Phase 3 through trade.raw
 * and asserts against the expected_outcomes.csv ground truth.
 */
@SpringBootTest
@Testcontainers
class FullPipelineIntegrationTest {

    private static final Logger log = LoggerFactory.getLogger(FullPipelineIntegrationTest.class);

    @Container
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:3.8.0");

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    private static final Path DATA_DIR = Path.of("../trade-producer/data");

    @Autowired KafkaTemplate<String, String> template;
    @Autowired TradeRawListener listener;
    @Autowired HarnessFlags flags;
    @Autowired ObjectMapper mapper;

    @BeforeAll
    static void ensureDatasetExists() {
        assertThat(Files.exists(DATA_DIR.resolve("trades.jsonl")))
                .as("canonical dataset missing — run `make generate-data` or start the trade-producer once")
                .isTrue();
        assertThat(Files.exists(DATA_DIR.resolve("expected_outcomes.csv")))
                .as("expected outcomes CSV missing")
                .isTrue();
    }

    @Test
    void datasetReachesExpectedOutcomesAcrossStages() throws Exception {
        listener.resetRuntimeState();

        List<GeneratedRow> rows = loadDataset();
        assertThat(rows).hasSize(500);

        Set<String> expectedDlqIds = new HashSet<>();
        for (GeneratedRow r : rows) {
            if ("DLQ".equals(r.expectedOutcome())) {
                expectedDlqIds.add(r.messageId());
            }
        }
        assertThat(expectedDlqIds).hasSize(22);

        // Produce the full dataset
        for (GeneratedRow r : rows) {
            var pr = new ProducerRecord<>(
                    Topics.TRADE_RAW,
                    null,
                    r.key(),
                    r.payloadJson(),
                    r.toHeaders()
            );
            template.send(pr).get(5, TimeUnit.SECONDS);
        }
        log.info("Produced {} records to {}", rows.size(), Topics.TRADE_RAW);

        // Wait until all 500 input records reach a terminal state.
        // Terminal states for dlq-harness:
        //   - parsed (valid / delayed / business exceptions parsed by harness)
        //   - parseFailures (malformed JSON dead-lettered)
        //   - duplicatesIgnored (contract §6: duplicate messageId ignored)
        await().atMost(30, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> {
                    long terminalCount = listener.parsed.get()
                            + listener.parseFailures.get()
                            + listener.duplicatesIgnored.get();
                    assertThat(terminalCount).isEqualTo(rows.size());
                });

        // Deliveries include retries for SIMULATE_TIMEOUT records (14 retries)
        assertThat(listener.received.get()).isGreaterThanOrEqualTo(rows.size());
        assertThat(listener.duplicatesIgnored.get()).isEqualTo(25);
        assertThat(listener.parseFailures.get()).isEqualTo(22);

        // Consume and assert DLQ contents
        Map<String, ConsumerRecord<String, String>> dlqByMessageId = consumeDlq(expectedDlqIds.size());
        assertThat(dlqByMessageId.keySet()).containsExactlyInAnyOrderElementsOf(expectedDlqIds);

        // Verify diagnostic headers on every DLQ record
        for (ConsumerRecord<String, String> dlqRec : dlqByMessageId.values()) {
            var headers = dlqRec.headers();
            assertThat(HeaderBuilder.get(headers, EventHeaders.FAILED_STAGE))
                    .isEqualTo(Stages.INGESTION);
            assertThat(HeaderBuilder.get(headers, EventHeaders.FAILED_BY_SERVICE))
                    .isEqualTo("dlq-harness");
            assertThat(HeaderBuilder.get(headers, EventHeaders.ERROR_TYPE))
                    .isEqualTo("PERMANENT");
            assertThat(HeaderBuilder.get(headers, EventHeaders.RETRY_COUNT))
                    .isEqualTo("0");
            assertThat(HeaderBuilder.get(headers, EventHeaders.ORIGINAL_TOPIC))
                    .isEqualTo(Topics.TRADE_RAW);
            assertThat(headers.lastHeader("kafka_dlt-original-topic")).isNotNull();
            assertThat(headers.lastHeader(EventHeaders.FIRST_FAILURE_TS)).isNotNull();
        }
    }

    @Test
    void transientRetryExhaustsToDlqWhenForced() throws Exception {
        // Real transient retry exhaustion verification using the harness exhaust flag:
        // Set flags.exhaust = true, send one valid trade.
        // The listener throws TransientProcessingException on every attempt.
        // The DefaultErrorHandler retries 3 times (1s, 2s, 4s = 7s backoff) then dead-letters to deadletter.trade.
        flags.setExhaust(true);
        String testMessageId = "MSG-EXHAUST-" + UUID.randomUUID();
        String testCorrId = "CORR-EXHAUST-" + UUID.randomUUID();
        String validPayload = "{\"messageHeader\":{\"messageId\":\"" + testMessageId + "\"},\"trade\":{\"tradeId\":\"TRD-EXHAUST-1\"}}";

        try {
            var headers = new RecordHeaders();
            headers.add(EventHeaders.MESSAGE_ID, testMessageId.getBytes(StandardCharsets.UTF_8));
            headers.add(EventHeaders.CORRELATION_ID, testCorrId.getBytes(StandardCharsets.UTF_8));
            headers.add(EventHeaders.EVENT_TYPE, "NEW_TRADE".getBytes(StandardCharsets.UTF_8));

            var pr = new ProducerRecord<>(Topics.TRADE_RAW, null, "TRD-EXHAUST-1", validPayload, headers);
            template.send(pr).get(5, TimeUnit.SECONDS);

            // Wait for the single exhausted record to appear on the DLQ
            ConsumerRecord<String, String> dlqRec = null;
            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
            props.put(ConsumerConfig.GROUP_ID_CONFIG, "exhaust-test-" + UUID.randomUUID());
            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

            long deadline = System.currentTimeMillis() + 15_000L;
            try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
                consumer.subscribe(List.of(Topics.DEADLETTER_TRADE));
                while (System.currentTimeMillis() < deadline && dlqRec == null) {
                    var records = consumer.poll(Duration.ofMillis(500));
                    for (var record : records) {
                        String mid = HeaderBuilder.get(record.headers(), EventHeaders.MESSAGE_ID);
                        if (testMessageId.equals(mid)) {
                            dlqRec = record;
                            break;
                        }
                    }
                }
            }

            assertThat(dlqRec).as("Forced-exhaustion trade should arrive on DLQ").isNotNull();
            var dlqHeaders = dlqRec.headers();
            assertThat(HeaderBuilder.get(dlqHeaders, EventHeaders.FAILED_STAGE)).isEqualTo(Stages.INGESTION);
            assertThat(HeaderBuilder.get(dlqHeaders, EventHeaders.FAILED_BY_SERVICE)).isEqualTo("dlq-harness");
            assertThat(HeaderBuilder.get(dlqHeaders, EventHeaders.ERROR_TYPE)).isEqualTo("TRANSIENT");
            assertThat(HeaderBuilder.get(dlqHeaders, EventHeaders.RETRY_COUNT)).isEqualTo("3");
            assertThat(HeaderBuilder.get(dlqHeaders, EventHeaders.ORIGINAL_TOPIC)).isEqualTo(Topics.TRADE_RAW);
            assertThat(dlqHeaders.lastHeader("kafka_dlt-original-topic")).isNotNull();
        } finally {
            flags.setExhaust(false);
        }
    }

    private List<GeneratedRow> loadDataset() throws Exception {
        Map<String, String> expected = new HashMap<>();
        for (String line : Files.readAllLines(DATA_DIR.resolve("expected_outcomes.csv"))) {
            if (line.startsWith("messageId,") || line.isBlank()) continue;
            String[] parts = line.split(",", -1);
            if (parts.length >= 4) {
                expected.put(parts[0], parts[3]);
            }
        }

        List<GeneratedRow> out = new ArrayList<>();
        for (String line : Files.readAllLines(DATA_DIR.resolve("trades.jsonl"))) {
            if (line.isBlank()) continue;
            JsonNode env = mapper.readTree(line);
            JsonNode headers = env.path("headers");
            String messageId = headers.path(EventHeaders.MESSAGE_ID).asText();
            String correlationId = headers.path(EventHeaders.CORRELATION_ID).asText();
            String eventType = headers.path(EventHeaders.EVENT_TYPE).asText("NEW_TRADE");
            String schemaVersion = headers.path(EventHeaders.SCHEMA_VERSION).asText("capstone-fpml-json-1.0");
            String createdTimestamp = headers.path(EventHeaders.CREATED_TS).asText();
            boolean simTo = headers.path(EventHeaders.SIMULATE_TIMEOUT).asBoolean(false);
            String payload = env.path("payload").asText();
            String scenario = env.path("scenario").asText();
            String outcome = expected.getOrDefault(messageId, "OTHER");

            out.add(new GeneratedRow(messageId, correlationId, eventType,
                    schemaVersion, createdTimestamp, simTo, payload, scenario, outcome, mapper));
        }
        return out;
    }

    private Map<String, ConsumerRecord<String, String>> consumeDlq(int expectedCount) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "dlq-test-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        Map<String, ConsumerRecord<String, String>> byMessageId = new HashMap<>();
        long deadline = System.currentTimeMillis() + 15_000L;

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(Topics.DEADLETTER_TRADE));
            while (System.currentTimeMillis() < deadline && byMessageId.size() < expectedCount) {
                var records = consumer.poll(Duration.ofMillis(500));
                for (var r : records) {
                    String messageId = HeaderBuilder.get(r.headers(), EventHeaders.MESSAGE_ID);
                    if (messageId != null) {
                        byMessageId.put(messageId, r);
                    }
                }
            }
        }
        return byMessageId;
    }

    record GeneratedRow(
            String messageId,
            String correlationId,
            String eventType,
            String schemaVersion,
            String createdTimestamp,
            boolean simulateTimeout,
            String payloadJson,
            String scenario,
            String expectedOutcome,
            ObjectMapper mapper
    ) {
        public String key() {
            if ("MALFORMED".equals(scenario)) {
                return messageId;
            }
            try {
                return mapper.readTree(payloadJson).path("trade").path("tradeId").asText(messageId);
            } catch (Exception e) {
                return messageId;
            }
        }

        public RecordHeaders toHeaders() {
            var h = new RecordHeaders();
            add(h, EventHeaders.MESSAGE_ID, messageId);
            add(h, EventHeaders.CORRELATION_ID, correlationId);
            add(h, EventHeaders.EVENT_TYPE, eventType);
            add(h, EventHeaders.SCHEMA_VERSION, schemaVersion);
            add(h, EventHeaders.CREATED_TS, createdTimestamp);
            if (simulateTimeout) {
                add(h, EventHeaders.SIMULATE_TIMEOUT, "true");
            }
            return h;
        }

        private static void add(RecordHeaders h, String key, String value) {
            if (value != null) {
                h.add(key, value.getBytes(StandardCharsets.UTF_8));
            }
        }
    }
}
