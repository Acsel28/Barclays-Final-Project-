package com.capstone.harness.api;

import com.capstone.harness.config.HarnessFlags;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/api/harness")
public class HarnessFlagsController {

    private final HarnessFlags flags;

    public HarnessFlagsController(HarnessFlags flags) { this.flags = flags; }

    @PostMapping("/exhaust")
    public Map<String, Object> exhaust(@RequestParam boolean enabled) {
        flags.setExhaust(enabled);
        return Map.of("exhaust", enabled);
    }

    @GetMapping("/exhaust")
    public Map<String, Object> exhaust() {
        return Map.of("exhaust", flags.exhaust());
    }
}
