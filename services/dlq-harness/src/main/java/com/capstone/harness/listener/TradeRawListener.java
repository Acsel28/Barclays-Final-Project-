package com.capstone.harness.listener;

import com.capstone.events.EventHeaders;
import com.capstone.events.Topics;
import com.capstone.events.error.PermanentProcessingException;
import com.capstone.events.error.TransientProcessingException;
import com.capstone.events.headers.HeaderBuilder;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class TradeRawListener {

    private static final Logger log = LoggerFactory.getLogger(TradeRawListener.class);

    /** Harness-only header used to force the retry-exhaustion path. */
    public static final String HARNESS_EXHAUST = "harnessExhaust";

    private final ObjectMapper mapper;

    // Tracks messageIds for which we've already thrown the simulateTimeout error.
    // On retry, the same messageId arrives -> we skip the throw and pass.
    private final Set<String> timeoutThrownOnce = ConcurrentHashMap.newKeySet();

    // Public so HarnessStatsController (different package) can read them.
    public final AtomicLong received = new AtomicLong();
    public final AtomicLong parsed = new AtomicLong();
    public final AtomicLong parseFailures = new AtomicLong();
    public final AtomicLong transientThrows = new AtomicLong();
    public final AtomicLong timeoutRetriesPassed = new AtomicLong();

    public TradeRawListener(ObjectMapper mapper) { this.mapper = mapper; }

    @KafkaListener(
            topics = Topics.TRADE_RAW,
            groupId = "dlq-harness-group",
            containerFactory = "ingestionListenerContainerFactory"
    )
    public void onTradeRaw(ConsumerRecord<String, String> record) {
        received.incrementAndGet();
        String messageId = HeaderBuilder.get(record.headers(), EventHeaders.MESSAGE_ID);

        // --- harness-only forced exhaustion ------------------------------------
        // Every attempt throws transient -> 3 retries (1s/2s/4s) -> DLQ retryCount=3.
        if ("true".equals(HeaderBuilder.get(record.headers(), HARNESS_EXHAUST))) {
            transientThrows.incrementAndGet();
            log.info("harnessExhaust=true -> forced TransientProcessingException");
            throw new TransientProcessingException("demo: forced exhaustion");
        }

        // --- simulateTimeout demo path -----------------------------------------
        // First attempt: throw transient. Retry: pass (Set already contains id).
        String simTimeout = HeaderBuilder.get(record.headers(), EventHeaders.SIMULATE_TIMEOUT);
        if ("true".equals(simTimeout)) {
            if (timeoutThrownOnce.add(messageId)) {
                transientThrows.incrementAndGet();
                log.info("simulateTimeout=true -> throwing TransientProcessingException (first attempt)");
                throw new TransientProcessingException("simulateTimeout=true; throwing on first attempt");
            }
            timeoutRetriesPassed.incrementAndGet();
            log.info("simulateTimeout=true -> retry succeeded, processing normally");
        }

        // --- parse path --------------------------------------------------------
        JsonNode root;
        try {
            root = mapper.readTree(record.value());
        } catch (Exception e) {
            parseFailures.incrementAndGet();
            log.warn("Malformed JSON (messageId={}, key={}): {}",
                    messageId, record.key(), e.getMessage());
            throw new PermanentProcessingException("Malformed JSON: " + e.getMessage(), e);
        }

        // --- minimal business validation (harness only, not STP) --------------
        JsonNode trade = root.path("trade");
        String tradeId = trade.path("tradeId").asText(null);
        if (tradeId == null || tradeId.isBlank()) {
            parseFailures.incrementAndGet();
            log.warn("Missing tradeId (messageId={})", messageId);
            throw new PermanentProcessingException("trade.tradeId missing");
        }

        parsed.incrementAndGet();
        log.info("OK tradeId={} productType={}", tradeId, trade.path("productType").asText("?"));
    }
}
