package com.capstone.producer.cli;

import java.nio.file.Path;

public record CliOptions(
        int count,
        long seed,
        Integer rate,          // msgs/sec, null = no delay
        String scenario,       // single scenario name or null for mix
        Path file,             // replay-from-file path or null
        boolean dryRun,
        Path outputDir
) {}
