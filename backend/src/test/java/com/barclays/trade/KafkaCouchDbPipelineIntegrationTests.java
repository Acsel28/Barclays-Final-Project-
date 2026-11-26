package com.barclays.trade;

import com.barclays.trade.enums.TradeStatus;
import com.barclays.trade.model.Confirmation;
import com.barclays.trade.model.Trade;
import com.barclays.trade.model.TradeException;
import com.barclays.trade.model.WorkItem;
import com.barclays.trade.repository.ConfirmationRepository;
import com.barclays.trade.repository.ExceptionRepository;
import com.barclays.trade.repository.IdempotencyRepository;
import com.barclays.trade.repository.TradeRepository;
import com.barclays.trade.repository.WorkItemRepository;
import com.barclays.trade.service.IdempotencyService;
import com.barclays.trade.service.ExceptionCategoryWireMapper;
import com.barclays.trade.service.TradeAcceptedOutboxFactory;
import com.barclays.trade.service.TradeIngestionService;
import com.barclays.trade.service.TradeRawIngestionListener;
import com.capstone.events.EventHeaders;
import com.capstone.events.EventType;
import com.capstone.events.Stages;
import com.capstone.events.Topics;
import com.capstone.events.model.MessageHeader;
import com.capstone.events.model.ExceptionCreatedMessage;
import com.capstone.events.model.ManualReviewRequiredMessage;
import com.capstone.events.model.TradeMessage;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Runs the production listeners, outbox publisher, Kafka and CouchDB against disposable containers. */
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "spring.kafka.consumer.auto-offset-reset=earliest",
        "app.outbox.poll-interval=100ms",
        "app.outbox.send-timeout=5s",
        "app.outbox.batch-size=100",
        "management.health.kafka.enabled=false"
})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class KafkaCouchDbPipelineIntegrationTests {
    private static final String COUCH_USER = "phase4-test";
    private static final String COUCH_PASSWORD = "phase4-test-password";
    private static final String SCHEMA = "capstone-fpml-json-1.0";

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.0"));

    @Container
    static final GenericContainer<?> COUCH = new GenericContainer<>(DockerImageName.parse("couchdb:3.3"))
            .withExposedPorts(5984)
            .withEnv("COUCHDB_USER", COUCH_USER)
            .withEnv("COUCHDB_PASSWORD", COUCH_PASSWORD);

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.kafka.consumer.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("app.couchdb.url", () -> "http://" + COUCH.getHost() + ":" + COUCH.getMappedPort(5984));
        registry.add("app.couchdb.username", () -> COUCH_USER);
        registry.add("app.couchdb.password", () -> COUCH_PASSWORD);
    }

    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired ObjectMapper mapper;
    @Autowired TradeRepository trades;
    @Autowired ConfirmationRepository confirmations;
    @Autowired ExceptionRepository exceptions;
    @Autowired WorkItemRepository workItems;
    @Autowired IdempotencyService idempotency;
    @Autowired IdempotencyRepository idempotencyRepository;
    @Autowired TradeIngestionService ingestion;
    @Autowired TradeAcceptedOutboxFactory acceptedOutbox;
    @Autowired org.springframework.web.context.WebApplicationContext webContext;

    @BeforeAll
    static void createDisposableDatabases() throws Exception {
        String root = "http://" + COUCH.getHost() + ":" + COUCH.getMappedPort(5984) + "/";
        String auth = java.util.Base64.getEncoder().encodeToString((COUCH_USER + ":" + COUCH_PASSWORD)
                .getBytes(StandardCharsets.UTF_8));
        try (HttpClient client = HttpClient.newHttpClient()) {
            for (String database : List.of("trades", "idempotency", "exceptions", "confirmations", "workitems", "audit", "reference_data")) {
                HttpRequest request = HttpRequest.newBuilder(URI.create(root + database))
                        .header("Authorization", "Basic " + auth).PUT(HttpRequest.BodyPublishers.noBody()).build();
                HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
                assertThat(response.statusCode()).as("create disposable CouchDB database %s", database)
                        .isIn(201, 202, 412);
            }
        }
        java.nio.file.Path seed = java.nio.file.Path.of("../database/seed/enrichment-reference-data.json");
        if (!java.nio.file.Files.exists(seed)) seed = java.nio.file.Path.of("database/seed/enrichment-reference-data.json");
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpRequest request = HttpRequest.newBuilder(URI.create(root + "reference_data/_bulk_docs"))
                    .header("Authorization", "Basic " + auth).header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"docs\":" + java.nio.file.Files.readString(seed) + "}")).build();
            assertThat(client.send(request, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(201);
        }
        try (AdminClient admin = AdminClient.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            List<NewTopic> topics = List.of(Topics.TRADE_RAW, Topics.TRADE_ACCEPTED, Topics.TRADE_ENRICHED,
                            Topics.STP_VALIDATED, Topics.CONFIRMATION_GENERATED, Topics.EXCEPTION_CREATED,
                            Topics.EXCEPTION_CLASSIFIED, Topics.WORKITEM_LINKED, Topics.MANUAL_REVIEW_REQUIRED,
                            Topics.DEADLETTER_TRADE).stream().map(name -> new NewTopic(name, 1, (short) 1)).toList();
            admin.createTopics(topics).all().get(20, TimeUnit.SECONDS);
        }
    }

    @Test
    void passFailAmendCancelDuplicatesAndDurableOutboxesRunThroughRealKafkaAndCouchDb() throws Exception {
        TradeMessage passV1 = message("MSG-PASS-1", "TRD-PASS", EventType.NEW_TRADE, 1,
                "PTY-CP-101", "FX_OPTION_STANDARD", new BigDecimal("1000000.000000000123"));
        publishRaw(passV1, true);
        await().atMost(Duration.ofSeconds(25)).pollInterval(Duration.ofMillis(150)).untilAsserted(() -> {
            Trade stored = trades.findById("TRD-PASS");
            assertThat(stored).isNotNull();
            assertThat(stored.getOutbox()).as("durable intents for trade %s", stored.getOutbox())
                    .allSatisfy(i -> assertThat(i.getStatus()).isEqualTo(Trade.OutboxIntent.Status.PUBLISHED));
            assertThat(idempotency.getStatus("MSG-PASS-1", Stages.INGESTION).state().name()).isEqualTo("COMPLETED");
            assertThat(idempotency.getStatus("MSG-PASS-1", Stages.INGESTION).attemptCount()).isEqualTo(2L);
            var enrichmentStatus = idempotency.getStatus("MSG-PASS-1", Stages.ENRICHMENT);
            assertThat(enrichmentStatus).as("enrichment idempotency status").isNotNull();
            assertThat(enrichmentStatus.state()).as("enrichment idempotency details: %s", enrichmentStatus)
                    .isEqualTo(com.barclays.trade.model.IdempotencyRecord.Status.COMPLETED);
            assertThat(stored.getStatus()).isEqualTo(TradeStatus.CONFIRMED);
            assertThat(idempotency.getStatus("MSG-PASS-1", Stages.ENRICHMENT).state().name()).isEqualTo("COMPLETED");
            assertThat(idempotency.getStatus("MSG-PASS-1", Stages.STP_VALIDATION).state().name()).isEqualTo("COMPLETED");
            assertThat(idempotency.getStatus("MSG-PASS-1", Stages.CONFIRMATION).state().name()).isEqualTo("COMPLETED");
        });
        Confirmation confirmationV1 = confirmations.findOptionalById("CNF-TRD-PASS-1");
        assertThat(confirmationV1).isNotNull();
        assertThat(confirmationV1.getTradeVersion()).isEqualTo(1);
        assertThat(confirmationV1.getContractTermsSnapshot().economics().notionalAmount())
                .isEqualByComparingTo("1000000.000000000123");
        assertThat(exceptions.findAll()).noneMatch(row -> "TRD-PASS".equals(row.get("tradeId")));
        assertThat(workItems.findAll()).noneMatch(row -> "TRD-PASS".equals(row.get("tradeId")));
        var api = org.springframework.test.web.servlet.setup.MockMvcBuilders.webAppContextSetup(webContext).build();
        api.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/actuator/prometheus"))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.status().isOk())
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.content()
                        .string(org.hamcrest.Matchers.allOf(org.hamcrest.Matchers.containsString("spring_kafka_listener_seconds_bucket"),
                                org.hamcrest.Matchers.containsString("trade_processing_e2e_seconds_bucket"))));
        api.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/actuator/health/readiness"))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.status().isOk());
        api.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/api/v1/trades/TRD-PASS"))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.status().isOk())
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath("$.data.status").value("CONFIRMED"))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath("$.data.contractFinancialDecimals['economics.notionalAmount']").value("1000000.000000000123"));

        TradeMessage amendV2 = message("MSG-PASS-2", "TRD-PASS", EventType.AMEND, 2,
                "PTY-CP-101", "FX_OPTION_STANDARD", new BigDecimal("2000000.000000000456"));
        publishRaw(amendV2);
        await().atMost(Duration.ofSeconds(25)).pollInterval(Duration.ofMillis(150)).untilAsserted(() -> {
            Trade stored = trades.findById("TRD-PASS");
            assertThat(stored.getContractTradeDetails().version()).isEqualTo(2);
            assertThat(stored.getStatus()).isEqualTo(TradeStatus.CONFIRMED);
            assertThat(stored.getOutbox()).allSatisfy(i -> assertThat(i.getStatus()).isEqualTo(Trade.OutboxIntent.Status.PUBLISHED));
            assertThat(idempotency.getStatus("MSG-PASS-2", Stages.CONFIRMATION).state().name()).isEqualTo("COMPLETED");
        });
        assertThat(confirmations.findOptionalById("CNF-TRD-PASS-2")).isNotNull();
        assertThat(confirmations.findOptionalById("CNF-TRD-PASS-1").getStatus()).isEqualTo("SUPERSEDED");
        assertThat(trades.findById("TRD-PASS").getTradeHistory()).hasSize(1);

        int confirmationCountBeforeAmendReplay = confirmations.findAll().size();
        publishRaw(amendV2);
        await().atMost(Duration.ofSeconds(10)).pollInterval(Duration.ofMillis(100)).untilAsserted(() -> {
            Trade stored = trades.findById("TRD-PASS");
            assertThat(stored.getContractTradeDetails().version()).isEqualTo(2);
            assertThat(stored.getTradeHistory()).hasSize(1);
            assertThat(stored.getStatus()).isEqualTo(TradeStatus.CONFIRMED);
        });
        assertThat(confirmations.findAll()).hasSize(confirmationCountBeforeAmendReplay);

        TradeMessage complianceFail = message("MSG-FAIL-COMPLIANCE", "TRD-FAIL-COMPLIANCE", EventType.NEW_TRADE, 1,
                "compliance review flag", "FX_OPTION_STANDARD", BigDecimal.TEN);
        publishRaw(complianceFail);
        awaitExceptionPipeline(complianceFail, true);

        TradeMessage ordinaryFail = message("MSG-FAIL-TEMPLATE", "TRD-FAIL-TEMPLATE", EventType.NEW_TRADE, 1,
                "PTY-CP-101", "NO_TEMPLATE", BigDecimal.TEN);
        publishRaw(ordinaryFail);
        awaitExceptionPipeline(ordinaryFail, false);

        int originalOutboxSize = trades.findById("TRD-PASS").getOutbox().size();
        publishRaw(passV1); // redelivery at trade.raw is skipped by persistent idempotency
        replayStoredEvent("TRD-PASS", Topics.TRADE_ACCEPTED);
        replayStoredEvent("TRD-PASS", Topics.TRADE_ENRICHED);
        replayStoredEvent("TRD-PASS", Topics.STP_VALIDATED);
        replayStoredEvent("TRD-FAIL-TEMPLATE", Topics.EXCEPTION_CREATED);
        replayStoredEvent("TRD-FAIL-TEMPLATE", Topics.EXCEPTION_CLASSIFIED);
        await().atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofMillis(100)).untilAsserted(() -> {
            assertThat(trades.findById("TRD-PASS").getOutbox()).hasSize(originalOutboxSize);
            assertThat(confirmations.findAll()).filteredOn(row -> "TRD-PASS".equals(row.get("tradeId"))).hasSize(2);
            assertThat(exceptions.findAll()).filteredOn(row -> "TRD-FAIL-TEMPLATE".equals(row.get("tradeId"))).hasSize(1);
            assertThat(workItems.findAll()).filteredOn(row -> "TRD-FAIL-TEMPLATE".equals(row.get("tradeId"))).hasSize(1);
        });

        TradeMessage cancel = message("MSG-PASS-CANCEL", "TRD-PASS", EventType.CANCEL, 2,
                "PTY-CP-101", "FX_OPTION_STANDARD", new BigDecimal("2000000.000000000456"));
        publishRaw(cancel);
        await().atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofMillis(100)).untilAsserted(() -> {
            Trade stored = trades.findById("TRD-PASS");
            assertThat(stored.getStatus()).isEqualTo(TradeStatus.CANCELLED);
            assertThat(stored.getContractTradeDetails().version()).isEqualTo(2);
            assertThat(stored.getTradeHistory()).hasSize(1);
            assertThat(idempotency.getStatus("MSG-PASS-CANCEL", Stages.INGESTION).state().name()).isEqualTo("COMPLETED");
        });
        publishRaw(amendV2); // late duplicate cannot reactivate the cancelled trade
        await().atMost(Duration.ofSeconds(10)).pollInterval(Duration.ofMillis(100))
                .until(() -> trades.findById("TRD-PASS").getStatus() == TradeStatus.CANCELLED);
        assertThat(confirmations.findAll()).filteredOn(row -> "TRD-PASS".equals(row.get("tradeId"))).hasSize(2);
        assertThat(confirmationV1.getContent()).contains("TRD-PASS"); // historical confirmation/PDF source remains stored
        assertThat(confirmations.findOptionalById("CNF-TRD-PASS-1").getStatus()).isEqualTo("SUPERSEDED");
        assertThat(confirmations.findOptionalById("CNF-TRD-PASS-2").getStatus()).isEqualTo("CANCELLED");
        api.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/api/v1/trades/TRD-PASS"))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath("$.data.status").value("CANCELLED"))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath("$.data.contractTradeDetails.version").value(2))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath("$.data.contractFinancialDecimals['economics.notionalAmount']").value("2000000.000000000456"));
        api.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/api/v1/confirmations/CNF-TRD-PASS-1"))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath("$.data.status").value("SUPERSEDED"));
        api.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/api/v1/confirmations/CNF-TRD-PASS-2"))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath("$.data.status").value("CANCELLED"));
        api.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/api/v1/confirmations/CNF-TRD-PASS-3"))
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.status().isNotFound());
    }

    @Test
    void businessDuplicatesAndConcurrentCreatesReusePersistentTradeIdentity() throws Exception {
        String suffix = UUID.randomUUID().toString();
        String tradeId = "TRD-DEDUP-" + suffix;
        TradeMessage original = message("MSG-DEDUP-" + suffix, tradeId, EventType.NEW_TRADE, 1,
                "PTY-CP-101", "FX_OPTION_STANDARD", new BigDecimal("123456.123456789"));
        publishRaw(original);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(confirmations.findOptionalById("CNF-" + tradeId + "-1")).isNotNull());
        TradeMessage resubmitted = new TradeMessage(new MessageHeader("MSG-RESUBMIT-" + suffix,
                "CORR-RESUBMIT-" + suffix, EventType.NEW_TRADE, original.messageHeader().schemaVersion(), Instant.now()), original.trade());
        publishRaw(original); publishRaw(resubmitted); publishRaw(original);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(idempotency.getStatus(resubmitted.messageHeader().messageId(), Stages.INGESTION).state().name()).isEqualTo("COMPLETED");
            assertThat(trades.findById(tradeId).getOutbox()).allSatisfy(intent ->
                    assertThat(intent.getStatus()).isEqualTo(Trade.OutboxIntent.Status.PUBLISHED));
            assertThat(confirmations.findAll()).filteredOn(row -> tradeId.equals(row.get("tradeId"))).hasSize(1);
            assertThat(trades.findById(tradeId).getLifecycleEvents()).hasSize(1);
        });
        // Fresh service instances retain protection; no in-memory cache is required after restart.
        var restartedClaims = new IdempotencyService(idempotencyRepository, Duration.ofSeconds(60));
        assertThat(restartedClaims.claim(original.messageHeader().messageId(), Stages.INGESTION,
                TradeRawIngestionListener.sha256(rawPayload(original)), "restarted-worker").outcome())
                .isEqualTo(IdempotencyService.Outcome.ALREADY_COMPLETED);
        var restartedIngestion = new com.barclays.trade.service.TradeIngestionService(trades,
                new com.barclays.trade.service.TradeMessageMapper());
        assertThat(restartedIngestion.ingestKafka(resubmitted, "different-envelope-hash", 1L,
                acceptedOutbox.create(resubmitted), () -> true).outcome())
                .isEqualTo(com.barclays.trade.service.TradeIngestionService.IngestionResult.Outcome.RECOVERED);

        String raceId = "TRD-RACE-" + suffix;
        TradeMessage first = message("MSG-RACE-A-" + suffix, raceId, EventType.NEW_TRADE, 1,
                "PTY-CP-101", "FX_OPTION_STANDARD", BigDecimal.TEN);
        TradeMessage second = new TradeMessage(new MessageHeader("MSG-RACE-B-" + suffix,
                "CORR-RACE-B", EventType.NEW_TRADE, first.messageHeader().schemaVersion(), Instant.now()), first.trade());
        try (var pool = Executors.newFixedThreadPool(2)) {
            var gate = new CountDownLatch(1);
            var a = pool.submit(() -> { gate.await(); return ingestion.ingestKafka(first,
                    TradeRawIngestionListener.sha256(mapper.writeValueAsString(first)), 1L, acceptedOutbox.create(first), () -> true); });
            var b = pool.submit(() -> { gate.await(); return ingestion.ingestKafka(second,
                    TradeRawIngestionListener.sha256(mapper.writeValueAsString(second)), 1L, acceptedOutbox.create(second), () -> true); });
            gate.countDown();
            assertThat(List.of(a.get(15, TimeUnit.SECONDS).outcome(), b.get(15, TimeUnit.SECONDS).outcome()))
                    .containsExactlyInAnyOrder(com.barclays.trade.service.TradeIngestionService.IngestionResult.Outcome.ACCEPTED,
                            com.barclays.trade.service.TradeIngestionService.IngestionResult.Outcome.RECOVERED);
        }
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(confirmations.findAll()).filteredOn(row -> raceId.equals(row.get("tradeId"))).hasSize(1);
            assertThat(trades.findById(raceId).getLifecycleEvents()).hasSize(1);
        });
    }

    @Test
    void paperTradePassesRealPipelineAndExportsAcceptance() throws Exception {
        var input=message("MSG-PAPER","TRD-PAPER",EventType.NEW_TRADE,1,"PTY-CP-101","FX_OPTION_STANDARD",new BigDecimal("1000000"));
        var t=input.trade();
        var paper=new TradeMessage(input.messageHeader(),new TradeMessage.Trade(t.tradeId(),t.version(),t.sourceSystemTradeId(),
                t.productType(),t.tradeDate(),t.effectiveDate(),t.maturityDate(),t.parties(),t.economics(),
                new TradeMessage.NonEconomicTerms("GENERIC"," paper ","FX_OPTION_STANDARD")));
        publishRaw(paper);
        await().atMost(Duration.ofSeconds(25)).untilAsserted(()->{
            assertThat(trades.findById("TRD-PAPER").getStatus()).isEqualTo(TradeStatus.CONFIRMED);
            assertThat(confirmations.findOptionalById("CNF-TRD-PAPER-1")).isNotNull();
        });
        assertThat(exceptions.findAll()).noneMatch(row->"TRD-PAPER".equals(row.get("tradeId")));
        var document=new com.barclays.trade.service.ConfirmationDocumentService(confirmations,trades).download("CNF-TRD-PAPER-1");
        try(var pdf=org.apache.pdfbox.Loader.loadPDF(document)) {
            assertThat(new org.apache.pdfbox.text.PDFTextStripper().getText(pdf)).contains("Confirmation and Acceptance","TRD-PAPER");
        }
    }

    @org.springframework.beans.factory.annotation.Value("${local.server.port}") int httpPort;

    @Test
    void realHttpLoginSharesKafkaTradesAndLogoutRevokesSession() throws Exception {
        var trade=message("MSG-AUTH-SHARED","TRD-AUTH-SHARED",EventType.NEW_TRADE,1,"PTY-CP-101","FX_OPTION_STANDARD",new BigDecimal("1000000"));
        publishRaw(trade);
        await().atMost(Duration.ofSeconds(25)).untilAsserted(()->assertThat(trades.findById("TRD-AUTH-SHARED").getStatus()).isEqualTo(TradeStatus.CONFIRMED));
        String root="http://localhost:"+httpPort;
        for (String account:List.of("user","admin")) {
            var cookies=new java.net.CookieManager(null,java.net.CookiePolicy.ACCEPT_ALL);
            try(var browser=HttpClient.newBuilder().cookieHandler(cookies).build()) {
                assertThat(browser.send(HttpRequest.newBuilder(URI.create(root+"/api/v1/trades/TRD-AUTH-SHARED")).GET().build(),HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(401);
                var csrf=browser.send(HttpRequest.newBuilder(URI.create(root+"/api/v1/auth/csrf")).GET().build(),HttpResponse.BodyHandlers.ofString());
                String token=(String)mapper.readValue(csrf.body(),Map.class).get("token");
                String password=account.equals("user")?"DemoUser123!":"DemoAdmin123!";
                var login=HttpRequest.newBuilder(URI.create(root+"/api/v1/auth/login")).header("X-CSRF-TOKEN",token)
                        .header("Content-Type","application/x-www-form-urlencoded").POST(HttpRequest.BodyPublishers.ofString(
                        "username="+account+"&password="+java.net.URLEncoder.encode(password,StandardCharsets.UTF_8))).build();
                assertThat(browser.send(login,HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(204);
                var stored=browser.send(HttpRequest.newBuilder(URI.create(root+"/api/v1/trades/TRD-AUTH-SHARED")).GET().build(),HttpResponse.BodyHandlers.ofString());
                assertThat(stored.statusCode()).isEqualTo(200);assertThat(stored.body()).contains("TRD-AUTH-SHARED");
                var current=browser.send(HttpRequest.newBuilder(URI.create(root+"/api/v1/auth/session")).GET().build(),HttpResponse.BodyHandlers.ofString());
                token=(String)mapper.readValue(current.body(),Map.class).get("csrfToken");
                var logout=HttpRequest.newBuilder(URI.create(root+"/api/v1/auth/logout")).header("X-CSRF-TOKEN",token).POST(HttpRequest.BodyPublishers.noBody()).build();
                assertThat(browser.send(logout,HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(204);
                assertThat(browser.send(HttpRequest.newBuilder(URI.create(root+"/api/v1/trades/TRD-AUTH-SHARED")).GET().build(),HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(401);
            }
        }
    }

    private void awaitExceptionPipeline(TradeMessage message, boolean reviewExpected) {
        await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(150)).untilAsserted(() -> {
            Trade trade = trades.findById(message.trade().tradeId());
            assertThat(trade).isNotNull();
            assertThat(trade.getStatus()).isEqualTo(TradeStatus.EXCEPTION);
            assertThat(trade.getOutbox()).allSatisfy(i -> assertThat(i.getStatus()).isEqualTo(Trade.OutboxIntent.Status.PUBLISHED));
            assertThat(idempotency.getStatus(message.messageHeader().messageId(), Stages.EXCEPTION_CREATION).state().name())
                    .isEqualTo("COMPLETED");
            assertThat(idempotency.getStatus(message.messageHeader().messageId(), Stages.CLASSIFICATION).state().name())
                    .isEqualTo("COMPLETED");
            assertThat(idempotency.getStatus(message.messageHeader().messageId(), Stages.WORKITEM_LINKING).state().name())
                    .isEqualTo("COMPLETED");
            assertThat(trade.getOutbox().stream().anyMatch(intent -> Topics.MANUAL_REVIEW_REQUIRED.equals(intent.getTopic())))
                    .isEqualTo(reviewExpected);
            assertThat(trade.getOutbox()).noneMatch(intent -> Topics.CONFIRMATION_GENERATED.equals(intent.getTopic()));
            assertThat(confirmations.findAll()).noneMatch(row -> message.trade().tradeId().equals(row.get("tradeId")));
            TradeException exception = exceptions.findOptionalById(trade.getExceptionId());
            assertThat(exception).isNotNull();
            assertThat(exception.getEvidence()).isNotEmpty();
            assertThat(exception.getDescription()).isNotBlank();
            assertThat(exception.getOwnerQueue()).isNotBlank();
            assertThat(exception.getPriority()).isNotNull();
            assertThat(exception.getWorkItemId()).isEqualTo("WI-" + exception.getExceptionId());
            WorkItem workItem = workItems.findOptionalById(exception.getWorkItemId());
            assertThat(workItem).isNotNull();
            assertThat(workItem.getExceptionId()).isEqualTo(exception.getExceptionId());
            assertThat(workItem.getTradeId()).isEqualTo(message.trade().tradeId());
            assertThat(workItem.getOwnerQueue()).isEqualTo(exception.getOwnerQueue());
            assertThat(workItem.getPriority()).isEqualTo(exception.getPriority());
            assertThat(workItem.getStatus()).isEqualTo("OPEN");
            Trade.OutboxIntent createdIntent = trade.getOutbox().stream()
                    .filter(intent -> Topics.EXCEPTION_CREATED.equals(intent.getTopic())).findFirst().orElseThrow();
            ExceptionCreatedMessage created = mapper.readValue(createdIntent.getPayload(), ExceptionCreatedMessage.class);
            assertThat(created.exception().exceptionId()).isEqualTo(exception.getExceptionId());
            assertThat(created.exception().tradeVersion()).isEqualTo(message.trade().version());
            assertThat(created.exception().reasonCode()).isEqualTo(exception.getSourceReasonCode());
            assertThat(created.exception().details()).contains(exception.getEvidence().getFirst());
            assertThat(created.exception().category())
                    .isEqualTo(ExceptionCategoryWireMapper.map(exception.getCategory()).wireCategory());
            if (reviewExpected) {
                assertThat(exception.getCategory().name()).isEqualTo("COMPLIANCE_REVIEW");
                Trade.OutboxIntent reviewIntent = trade.getOutbox().stream()
                        .filter(intent -> Topics.MANUAL_REVIEW_REQUIRED.equals(intent.getTopic())).findFirst().orElseThrow();
                ManualReviewRequiredMessage review = mapper.readValue(reviewIntent.getPayload(), ManualReviewRequiredMessage.class);
                assertThat(review.manualReview().manualReviewId()).isEqualTo("MR-" + exception.getExceptionId());
                assertThat(review.manualReview().workItemId()).isEqualTo(workItem.getWorkItemId());
            }
        });
    }

    private String rawPayload(TradeMessage message) {
        var body = (tools.jackson.databind.node.ObjectNode) mapper.valueToTree(message);
        ((tools.jackson.databind.node.ObjectNode) body.path("trade").path("economics"))
                .put("notionalAmount", message.trade().economics().notionalAmount().toPlainString());
        return mapper.writeValueAsString(body);
    }

    private void publishRaw(TradeMessage message) throws Exception { publishRaw(message, false); }

    private void publishRaw(TradeMessage message, boolean simulateTimeout) throws Exception {
        String payload = rawPayload(message);
        var header = message.messageHeader();
        ProducerRecord<String, String> record = new ProducerRecord<>(Topics.TRADE_RAW, message.trade().tradeId(), payload);
        add(record, EventHeaders.MESSAGE_ID, header.messageId());
        add(record, EventHeaders.CORRELATION_ID, header.correlationId());
        add(record, EventHeaders.EVENT_TYPE, header.eventType().name());
        add(record, EventHeaders.SCHEMA_VERSION, header.schemaVersion());
        add(record, EventHeaders.CREATED_TS, header.createdTimestamp().toString());
        if (simulateTimeout) add(record, EventHeaders.SIMULATE_TIMEOUT, "true");
        kafka.send(record).get(10, TimeUnit.SECONDS);
    }

    @Test
    void persistentClaimRaceLeaseTakeoverAndFencingUseCouchDbCas() throws Exception {
        String messageId = "MSG-RACE-" + UUID.randomUUID();
        IdempotencyService shortLease = new IdempotencyService(idempotencyRepository, Duration.ofMillis(800));
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var first = executor.submit(() -> concurrentClaim(shortLease, messageId, "owner-a", ready, start));
            var second = executor.submit(() -> concurrentClaim(shortLease, messageId, "owner-b", ready, start));
            ready.await(3, TimeUnit.SECONDS);
            start.countDown();
            var a = first.get(5, TimeUnit.SECONDS);
            var b = second.get(5, TimeUnit.SECONDS);
            assertThat(List.of(a.outcome(), b.outcome()))
                    .containsExactlyInAnyOrder(IdempotencyService.Outcome.ACQUIRED, IdempotencyService.Outcome.IN_PROGRESS);
            var stale = a.claim() == null ? b.claim() : a.claim();
            await().pollInterval(Duration.ofMillis(20)).atMost(Duration.ofSeconds(3)).until(() ->
                    !shortLease.getStatus(messageId, Stages.INGESTION).leaseExpiresAt().isAfter(Instant.now()));
            var reclaimed = shortLease.claim(messageId, Stages.INGESTION, "same-hash", "owner-c");
            assertThat(reclaimed.outcome()).isEqualTo(IdempotencyService.Outcome.ACQUIRED);
            assertThat(reclaimed.claim().fencingToken()).isEqualTo(2);
            assertThat(shortLease.complete(stale).outcome()).isEqualTo(IdempotencyService.TransitionOutcome.STALE_CLAIM);
            assertThat(shortLease.complete(reclaimed.claim()).outcome()).isEqualTo(IdempotencyService.TransitionOutcome.COMPLETED);
            assertThat(new IdempotencyService(idempotencyRepository, Duration.ofSeconds(1))
                    .getStatus(messageId, Stages.INGESTION).state().name()).isEqualTo("COMPLETED");
        }
    }

    @Test
    void redeliveryRecoversTradeAndOutboxSavedBeforeIdempotencyCompletion() throws Exception {
        TradeMessage message = message("MSG-CRASH-RECOVERY", "TRD-CRASH-RECOVERY", EventType.NEW_TRADE, 1,
                "PTY-CP-101", "FX_OPTION_STANDARD", new BigDecimal("345678901234567890.123456789"));
        String raw = rawPayload(message);
        String hash = TradeRawIngestionListener.sha256(raw);
        var claim = idempotency.claim(message.messageHeader().messageId(), Stages.INGESTION, hash, "simulated-worker");
        assertThat(claim.outcome()).isEqualTo(IdempotencyService.Outcome.ACQUIRED);
        var persisted = ingestion.ingestKafka(message, hash, claim.claim().fencingToken(), acceptedOutbox.create(message), () -> true);
        assertThat(persisted.outcome()).isEqualTo(TradeIngestionService.IngestionResult.Outcome.ACCEPTED);
        assertThat(idempotency.fail(claim.claim(), "simulated crash before completion").outcome())
                .isEqualTo(IdempotencyService.TransitionOutcome.FAILED);

        publishRaw(message);

        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(100)).untilAsserted(() -> {
            Trade stored = trades.findById(message.trade().tradeId());
            assertThat(stored).isNotNull();
            assertThat(stored.getStatus()).isEqualTo(TradeStatus.CONFIRMED);
            assertThat(stored.getOutbox()).allSatisfy(intent -> assertThat(intent.getStatus())
                    .isEqualTo(Trade.OutboxIntent.Status.PUBLISHED));
            assertThat(idempotency.getStatus(message.messageHeader().messageId(), Stages.INGESTION).state().name())
                    .isEqualTo("COMPLETED");
            assertThat(idempotency.getStatus(message.messageHeader().messageId(), Stages.ENRICHMENT).state().name())
                    .isEqualTo("COMPLETED");
            assertThat(stored.canonicalTerms().contractTerms().economics().notionalAmount().toPlainString())
                    .isEqualTo("345678901234567890.123456789");
        });
    }

    private static IdempotencyService.ClaimResult concurrentClaim(IdempotencyService service, String messageId,
                                                                   String owner, CountDownLatch ready,
                                                                   CountDownLatch start) throws InterruptedException {
        ready.countDown();
        start.await();
        return service.claim(messageId, Stages.INGESTION, "same-hash", owner);
    }

    private void replayStoredEvent(String tradeId, String topic) throws Exception {
        Trade trade = trades.findById(tradeId);
        Trade.OutboxIntent intent = trade.getOutbox().stream().filter(i -> topic.equals(i.getTopic())).findFirst().orElseThrow();
        ProducerRecord<String, String> duplicate = new ProducerRecord<>(topic, intent.getKey(), intent.getPayload());
        intent.getHeaders().forEach((name, value) -> add(duplicate, name, value));
        kafka.send(duplicate).get(10, TimeUnit.SECONDS);
    }

    private static void add(ProducerRecord<String, String> record, String name, String value) {
        record.headers().add(new RecordHeader(name, value.getBytes(StandardCharsets.UTF_8)));
    }

    /** Fixed per run: AMEND/CANCEL must carry the same dates as their NEW_TRADE to match stored terms. */
    private static final LocalDate TRADE_DATE = LocalDate.now(java.time.ZoneOffset.UTC);

    private static TradeMessage message(String messageId, String tradeId, EventType event, int version,
                                       String counterparty, String template, BigDecimal notional) {
        MessageHeader header = new MessageHeader(messageId, "CORR-" + tradeId, event, SCHEMA,
                Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS));
        // Dates follow the event timestamp so the NEW_TRADE event-age STP rule sees a same-day booking.
        LocalDate tradeDate = TRADE_DATE;
        TradeMessage.Trade terms = new TradeMessage.Trade(tradeId, version, "SRC-" + tradeId, "FX_OPTION",
                tradeDate, tradeDate.plusDays(2), tradeDate.plusMonths(3),
                List.of(new TradeMessage.Party("BANK", "PTY-BANK-001"),
                        new TradeMessage.Party("COUNTERPARTY", counterparty)),
                new TradeMessage.Economics(notional, "USD", "BUY", "CALL", new BigDecimal("1.0850000000001"),
                        "EUR/USD", new BigDecimal("12.000000000003"), "USD"),
                new TradeMessage.NonEconomicTerms("GENERIC", "ELECTRONIC", template));
        return new TradeMessage(header, terms);
    }

}
