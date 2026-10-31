package com.capstone.harness.api;

import com.capstone.harness.listener.TradeRawListener;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/harness")
public class HarnessStatsController {

    private final TradeRawListener listener;

    public HarnessStatsController(TradeRawListener listener) { this.listener = listener; }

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
}
