package com.capstone.producer.cli;

import com.capstone.producer.generator.GeneratedRecord;
import com.capstone.producer.generator.TradeGenerator;
import com.capstone.producer.io.OutputWriter;
import com.capstone.producer.sender.TradeSender;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.nio.file.Path;
import java.util.List;

/**
 * CLI mode: `java -jar trade-producer.jar --count=500 --seed=42`
 * Runs the producer, writes files, then exits (System.exit) so Maven / shell return.
 * No-arg startup -> web mode -> wait for REST trigger.
 */
@Component
public class CliRunner implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(CliRunner.class);

    private final TradeGenerator generator;
    private final TradeSender sender;
    private final OutputWriter writer;

    @Value("${producer.default-count:500}") int defaultCount;
    @Value("${producer.default-seed:42}")   long defaultSeed;
    @Value("${producer.output-dir:./data}") String defaultOutDir;

    public CliRunner(TradeGenerator generator, TradeSender sender, OutputWriter writer) {
        this.generator = generator;
        this.sender = sender;
        this.writer = writer;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        if (args.getSourceArgs().length == 0) {
            log.info("No CLI args — running in web mode. POST /api/producer/run to start.");
            return;
        }
        CliOptions opt = parse(args);
        log.info("CLI mode: {}", opt);
        execute(opt);
        System.exit(0); // release Tomcat thread so shell gets control back
    }

    public void execute(CliOptions opt) throws Exception {
        Path outDir = opt.outputDir();
        List<GeneratedRecord> records;
        if (opt.file() != null) {
            records = writer.readJsonl(opt.file());
            log.info("Replaying {} records from {}", records.size(), opt.file());
        } else {
            records = generator.generate(opt.count(), opt.seed(), opt.scenario());
            log.info("Generated {} records", records.size());
            writer.writeJsonl(records, outDir.resolve("trades.jsonl"));
            writer.writeExpectedOutcomes(records, outDir.resolve("expected_outcomes.csv"));
        }

        if (opt.dryRun()) {
            log.info("Dry run — not sending to Kafka.");
            return;
        }
        sender.sendAll(records, opt.rate());
        log.info("Done. Sent {} records to trade.raw", records.size());
    }

    private CliOptions parse(ApplicationArguments args) {
        int count = intOpt(args, "count", defaultCount);
        long seed = longOpt(args, "seed", defaultSeed);
        Integer rate = args.containsOption("rate") ? intOpt(args, "rate", 0) : null;
        String scenario = args.containsOption("scenario") ? one(args, "scenario") : null;
        Path file = args.containsOption("file") ? Path.of(one(args, "file")) : null;
        boolean dryRun = args.containsOption("dry-run");
        Path outDir = Path.of(args.containsOption("output-dir") ? one(args, "output-dir") : defaultOutDir);
        return new CliOptions(count, seed, rate, scenario, file, dryRun, outDir);
    }

    private static int intOpt(ApplicationArguments a, String k, int d) {
        if (!a.containsOption(k)) return d;
        return Integer.parseInt(a.getOptionValues(k).get(0));
    }

    private static long longOpt(ApplicationArguments a, String k, long d) {
        if (!a.containsOption(k)) return d;
        return Long.parseLong(a.getOptionValues(k).get(0));
    }

    private static String one(ApplicationArguments a, String k) {
        return a.getOptionValues(k).get(0);
    }
}
