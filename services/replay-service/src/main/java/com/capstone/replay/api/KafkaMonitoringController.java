package com.capstone.replay.api;

import com.capstone.replay.dlq.DlqIndex;
import com.capstone.events.Topics;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;

@RestController
@RequestMapping("/api/replay")
public class KafkaMonitoringController {
    private final DlqIndex index;
    private final MeterRegistry registry;
    private final String bootstrap;

    public KafkaMonitoringController(DlqIndex index, MeterRegistry registry,
            @Value("${spring.kafka.bootstrap-servers}") String bootstrap) {
        this.index = index;
        this.registry = registry;
        this.bootstrap = bootstrap;
        registry.gauge("replay.dlq.messages", index, value -> value.latestEntries().size());
        registry.gauge("replay.dlq.records", index, DlqIndex::size);
    }

    @GetMapping("/monitoring")
    public Map<String, Object> monitoring() {
        var result = new LinkedHashMap<String, Object>();
        result.put("dlqMessages", index.latestEntries().size());
        result.put("dlqRecords", index.size());
        result.put("replayPublished", count("PUBLISHED"));
        result.put("replayFailed", count("FAILED"));
        result.put("replayRejected", registry.find("replay.requests").counters().stream()
                .filter(c -> !"PUBLISHED".equals(c.getId().getTag("outcome"))
                        && !"FAILED".equals(c.getId().getTag("outcome")))
                .mapToDouble(c -> c.count()).sum());
        result.put("consumerLag", "Not available");
        result.put("topics", List.of());
        var config = new HashMap<String, Object>();
        config.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 4000);
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000);
        Admin admin = Admin.create(config);
        try {
            result.put("brokers", admin.describeCluster().nodes().get(4, TimeUnit.SECONDS).size());
            result.put("health", "UP");
            var names = List.of(Topics.TRADE_RAW, Topics.TRADE_ACCEPTED, Topics.TRADE_ENRICHED,
                    Topics.STP_VALIDATED, Topics.CONFIRMATION_GENERATED, Topics.EXCEPTION_CREATED,
                    Topics.DEADLETTER_TRADE);
            var descriptions = admin.describeTopics(names).allTopicNames().get(4, TimeUnit.SECONDS);
            var offsets = new HashMap<TopicPartition, OffsetSpec>();
            descriptions.values().forEach(t -> t.partitions().forEach(partition ->
                    offsets.put(new TopicPartition(t.name(), partition.partition()), OffsetSpec.latest())));
            var ends = admin.listOffsets(offsets).all().get(4, TimeUnit.SECONDS);
            result.put("topics", names.stream().map(name -> Map.of("name", name,
                    "logEndOffset", ends.entrySet().stream()
                            .filter(e -> e.getKey().topic().equals(name))
                            .mapToLong(e -> e.getValue().offset()).sum())).toList());
        } catch (Exception e) {
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            result.put("health", result.containsKey("brokers") ? "DEGRADED" : "DOWN");
            result.put("error", "Kafka metadata unavailable. Check broker connectivity and topic permissions.");
        } finally {
            admin.close(Duration.ofSeconds(1));
        }
        return result;
    }

    private double count(String outcome) {
        return registry.find("replay.requests").tag("outcome", outcome).counters().stream()
                .mapToDouble(c -> c.count()).sum();
    }
}
