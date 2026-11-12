package com.capstone.harness.api;

import com.capstone.events.idempotency.IdempotencyService;
import com.capstone.events.idempotency.InMemoryIdempotencyService;
import com.capstone.harness.listener.TradeRawListener;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/harness")
public class HarnessStatsController {

    private final TradeRawListener listener;
    private final IdempotencyService idempotency;

    public HarnessStatsController(TradeRawListener listener, IdempotencyService idempotency) {
        this.listener = listener;
        this.idempotency = idempotency;
    }

    @GetMapping("/stats")
    public Map<String, Object> stats() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("received", listener.received.get());
        m.put("parsed", listener.parsed.get());
        m.put("parseFailures", listener.parseFailures.get());
        m.put("transientThrows", listener.transientThrows.get());
        m.put("timeoutRetriesPassed", listener.timeoutRetriesPassed.get());
        m.put("duplicatesIgnored", listener.duplicatesIgnored.get());
        return m;
    }

    /**
     * Demo/load-test helper. Clears in-memory idempotency (so the same
     * deterministic messageIds can be produced again) and the run counters.
     * Micrometer counters are cumulative and are not reset.
     */
    @PostMapping("/reset")
    public Map<String, Object> reset() {
        if (idempotency instanceof InMemoryIdempotencyService inMemory) {
            inMemory.reset();
        }
        listener.resetRuntimeState();
        return stats();
    }
}
