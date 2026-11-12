package com.capstone.producer.api;

import com.capstone.producer.cli.CliOptions;
import com.capstone.producer.cli.CliRunner;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.nio.file.Path;
import java.util.Map;

/** Demo control — trigger a synthetic batch. NOT a trade-entry API. */
@RestController
@RequestMapping("/api/producer")
public class ProducerController {

    private final CliRunner runner;
    @Value("${producer.output-dir:./data}") String defaultOutDir;

    public ProducerController(CliRunner runner) { this.runner = runner; }

    @PostMapping("/run")
    public ResponseEntity<Map<String, Object>> run(
            @RequestParam(defaultValue = "500") int count,
            @RequestParam(defaultValue = "42") long seed,
            @RequestParam(required = false) Integer rate,
            @RequestParam(required = false) String scenario,
            @RequestParam(required = false) String outputDir) throws Exception {

        Path out = Path.of(outputDir != null && !outputDir.isBlank() ? outputDir : defaultOutDir);
        CliOptions opt = new CliOptions(count, seed, rate, scenario,
                null, false, out);
        runner.execute(opt);
        return ResponseEntity.ok(Map.of(
                "status", "ok",
                "count", count,
                "seed", seed,
                "scenario", scenario == null ? "MIXED" : scenario,
                "outputDir", out.toString()));
    }
}
