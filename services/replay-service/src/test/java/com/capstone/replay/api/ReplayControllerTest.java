package com.capstone.replay.api;

import com.capstone.replay.audit.ReplayAuditRepository;
import com.capstone.replay.dlq.DlqEntry;
import com.capstone.replay.dlq.DlqIndex;
import com.capstone.replay.replay.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.http.MediaType;
import java.time.Instant;
import java.util.Map;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class ReplayControllerTest {
    private final DlqIndex index = new DlqIndex();
    private final ReplayService service = mock(ReplayService.class);
    private MockMvc mvc;

    @BeforeEach
    void setup() {
        var controller = new ReplayController(index, service, mock(ReplayAuditRepository.class));
        controller.batchMax = 2;
        controller.batchRatePerSecond = 0;
        mvc = MockMvcBuilders.standaloneSetup(controller).defaultRequest(get("/").principal(() -> "admin")).build();
    }

    @Test
    void overviewFiltersLatestMessageAndKeepsRawListContract() throws Exception {
        var old = entry("M1", 1);
        var latest = entry("M1", 2);
        index.add(old); index.add(latest);
        when(service.decide("M1")).thenReturn(new ReplayService.Decision(ReplayDecision.REPLAYABLE, latest, null));
        mvc.perform(get("/api/replay/overview").param("search", "TRD-1").param("status", "REPLAYABLE"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.totalElements").value(1))
                .andExpect(jsonPath("$.content[0].entry.dlqOffset").value(2))
                .andExpect(jsonPath("$.content[0].decision").value("REPLAYABLE"))
                .andExpect(jsonPath("$.batchMax").value(2));
        mvc.perform(get("/api/replay/dlq")).andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2));
    }

    @Test
    void batchDeduplicatesAndReportsPartialRejections() throws Exception {
        when(service.replay("M1", "admin")).thenReturn(new ReplayResult("R1", "M1", "trade.raw", 1));
        mvc.perform(post("/api/replay/batch").contentType(MediaType.APPLICATION_JSON)
                .content("{\"messageIds\":[\"M1\",\"M1\"]}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.published").value(1));
        verify(service, times(1)).replay("M1", "admin");
        when(service.replay("M2", "admin")).thenThrow(new ReplayException(ReplayDecision.MAX_REPLAYS, "M2"));
        mvc.perform(post("/api/replay/batch").contentType(MediaType.APPLICATION_JSON)
                .content("{\"messageIds\":[\"M1\",\"M2\"]}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.published").value(1))
                .andExpect(jsonPath("$.rejected").value(1))
                .andExpect(jsonPath("$.results[1].status").value("MAX_REPLAYS"));
    }

    @Test
    void invalidBatchAndPermanentReplayKeepValidation() throws Exception {
        mvc.perform(post("/api/replay/batch").contentType(MediaType.APPLICATION_JSON)
                .content("{\"messageIds\":[\"M1\",\"M2\",\"M3\"]}")).andExpect(status().isBadRequest());
        mvc.perform(post("/api/replay/batch").contentType(MediaType.APPLICATION_JSON)
                .content("{\"messageIds\":[null]}")).andExpect(status().isBadRequest());
        verifyNoInteractions(service);
        when(service.replay("M1", "admin")).thenThrow(new ReplayException(ReplayDecision.NOT_REPLAYABLE, "M1"));
        mvc.perform(post("/api/replay/M1")).andExpect(status().isUnprocessableEntity())
                .andExpect(jsonPath("$.error").value("NOT_REPLAYABLE"));
    }

    @Test
    void batchPublishFailureIsReportedInsteadOfHidingPartialResults() throws Exception {
        when(service.replay("M1", "admin")).thenReturn(new ReplayResult("R1", "M1", "trade.raw", 1));
        when(service.replay("M2", "admin")).thenThrow(new RuntimeException("broker unavailable"));
        mvc.perform(post("/api/replay/batch").contentType(MediaType.APPLICATION_JSON)
                .content("{\"messageIds\":[\"M1\",\"M2\"]}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.published").value(1))
                .andExpect(jsonPath("$.failed").value(1));
    }


    @Test
    void monitoringGaugesReadActualIndexRatherThanInventingKafkaCounts() {
        var registry = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        new KafkaMonitoringController(index, registry, "localhost:9092");
        org.junit.jupiter.api.Assertions.assertEquals(0,
                registry.get("replay.dlq.messages").gauge().value());
        index.add(entry("M1", 1)); index.add(entry("M1", 2));
        org.junit.jupiter.api.Assertions.assertEquals(1,
                registry.get("replay.dlq.messages").gauge().value());
        org.junit.jupiter.api.Assertions.assertEquals(2,
                registry.get("replay.dlq.records").gauge().value());
    }

    private DlqEntry entry(String id, long offset) {
        return new DlqEntry(id, "TRD-1", "{}", "trade.raw", 0, 0, "INGESTION",
                "backend", "TRANSIENT", "TimeoutException", "timeout", 3,
                Instant.ofEpochSecond(offset), 0, offset, Instant.ofEpochSecond(offset), Map.of());
    }
}
