package com.capstone.replay.api;

import com.capstone.replay.audit.ReplayAuditEvent;
import com.capstone.replay.audit.ReplayAuditRepository;
import com.capstone.replay.dlq.DlqEntry;
import com.capstone.replay.dlq.DlqIndex;
import com.capstone.replay.replay.ReplayDecision;
import com.capstone.replay.replay.ReplayException;
import com.capstone.replay.replay.ReplayService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/replay")
public class ReplayController {

    private final DlqIndex index;
    private final ReplayService service;
    private final ReplayAuditRepository audit;

    @Value("${replay.batch-max:50}")
    int batchMax;

    @Value("${replay.batch-rate-per-second:5}")
    int batchRatePerSecond;

    public ReplayController(DlqIndex index, ReplayService service, ReplayAuditRepository audit) {
        this.index = index;
        this.service = service;
        this.audit = audit;
    }

    @GetMapping("/dlq")
    public List<DlqEntry> list(@RequestParam(defaultValue = "0") int page,
                               @RequestParam(defaultValue = "50") int size,
                               @RequestParam(required = false) String errorType) {
        int safeSize = Math.min(Math.max(size, 1), 200);
        return index.recent(page, safeSize, errorType);
    }

    @GetMapping("/dlq/{messageId}")
    public ResponseEntity<DlqEntry> peek(@PathVariable String messageId) {
        return index.latest(messageId)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    @PostMapping("/{messageId}")
    public ResponseEntity<?> replay(@PathVariable String messageId,
                                    @RequestParam(defaultValue = "system") String replayedBy) {
        try {
            return ResponseEntity.ok(service.replay(messageId, replayedBy));
        } catch (ReplayException e) {
            return ResponseEntity.status(statusFor(e.decision()))
                    .body(Map.of("error", e.decision().name(), "messageId", e.messageId()));
        }
    }

    @PostMapping("/batch")
    public ResponseEntity<?> replayBatch(@RequestBody(required = false) Map<String, List<String>> body,
                                         @RequestParam(defaultValue = "system") String replayedBy) {
        List<String> ids = body == null ? List.of() : body.getOrDefault("messageIds", List.of());
        if (ids.size() > batchMax) {
            return ResponseEntity.badRequest()
                    .body(Map.of("error", "Max " + batchMax + " per batch"));
        }

        int published = 0;
        int rejected = 0;
        for (String id : ids) {
            try {
                service.replay(id, replayedBy);
                published++;
            } catch (ReplayException e) {
                rejected++;
            }
            if (batchRatePerSecond > 0) {
                try {
                    Thread.sleep(1000L / batchRatePerSecond);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        return ResponseEntity.ok(Map.of(
                "requested", ids.size(),
                "published", published,
                "rejected", rejected));
    }

    @GetMapping("/history")
    public List<ReplayAuditEvent> history(@RequestParam(defaultValue = "50") int limit) {
        return audit.findRecent(Math.min(Math.max(limit, 1), 200));
    }

    private static HttpStatus statusFor(ReplayDecision decision) {
        return switch (decision) {
            case NOT_FOUND -> HttpStatus.NOT_FOUND;
            case NOT_REPLAYABLE -> HttpStatus.UNPROCESSABLE_ENTITY;
            case MAX_REPLAYS -> HttpStatus.TOO_MANY_REQUESTS;
            case IN_FLIGHT, ALREADY_SUCCEEDED -> HttpStatus.CONFLICT;
            case REPLAYABLE -> HttpStatus.OK;
        };
    }
}
