package com.barclays.trade.service;

import com.barclays.trade.repository.ExceptionRepository;
import com.barclays.trade.repository.TradeRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import java.time.*;
import java.util.*;
import java.util.stream.Collectors;
import static com.barclays.trade.service.AnalyticsData.*;

/** Deterministic K-Means, bounded iterations and an immutable in-memory snapshot. */
@Service
public class ClusteringService {
    public record TradeProfile(String tradeId, String productType, String currency, String jurisdiction,
            String status, Double amount, Double processingHours, Double pendingHours,
            int exceptionCount, int openExceptions, Instant receivedAt) {}
    public record CurrencyStats(int count, double averageAmount, double minimumAmount, double maximumAmount) {}
    public record ClusterSummary(int clusterId, int tradeCount, Map<String, CurrencyStats> amountsByCurrency,
            Double averageCompletedProcessingHours, Double averagePendingAgeHours,
            int exceptionAffectedTrades, int openExceptions, Map<String, Long> products,
            List<String> characteristics, List<String> representativeTradeIds) {}
    public record Assignment(String tradeId, int clusterId, double distanceToCentroid) {}
    public record Result(String modelVersion, Instant computedAt, int requestedClusters, int effectiveClusters,
            int totalRecords, int eligibleRecords, int excludedRecords, int iterations,
            List<String> features, List<ClusterSummary> clusters, List<Assignment> assignments, String message) {}
    record Model(Result result, List<TradeProfile> profiles, List<Map<String, Object>> exceptions,
            double[][] vectors, int[] labels) {}

    private final TradeRepository trades;
    private final ExceptionRepository exceptions;
    private final int defaultClusters;
    private final long cacheSeconds;
    private volatile Model cached;

    public ClusteringService(TradeRepository trades, ExceptionRepository exceptions,
            @Value("$" + "{app.analytics.cluster-count:3}") int defaultClusters,
            @Value("$" + "{app.analytics.cache-seconds:600}") long cacheSeconds) {
        this.trades = trades; this.exceptions = exceptions;
        validateCount(defaultClusters);
        if (cacheSeconds < 1) throw new IllegalArgumentException("Analytics cache seconds must be positive.");
        this.defaultClusters = defaultClusters; this.cacheSeconds = cacheSeconds;
    }
    public Result summary() { return model().result(); }
    Model model() {
        Model model = cached;
        if (model == null || model.result().computedAt().plusSeconds(cacheSeconds).isBefore(Instant.now())) {
            synchronized (this) {
                model = cached;
                if (model == null || model.result().computedAt().plusSeconds(cacheSeconds).isBefore(Instant.now()))
                    refresh(model == null ? defaultClusters : model.result().requestedClusters());
                model = cached;
            }
        }
        return model;
    }
    public synchronized Result refresh(Integer requestedClusters) {
        int k = requestedClusters == null ? defaultClusters : requestedClusters;
        validateCount(k);
        Model next = fit(trades.findAll(), exceptions.findAll(), k, Instant.now());
        cached = next; // Publish only after successful computation. Never called by trade processing.
        return next.result();
    }
    private static void validateCount(int k) {
        if (k < 2 || k > 10) throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Cluster count must be between 2 and 10.");
    }
    public Assignment tradeCluster(String tradeId) {
        Model model = model();
        if (model.profiles().stream().noneMatch(t -> t.tradeId().equals(tradeId)))
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Trade is absent or not eligible for clustering.");
        return model.result().assignments().stream().filter(a -> a.tradeId().equals(tradeId)).findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.CONFLICT, model.result().message()));
    }
    public List<TradeProfile> members(int clusterId, String version) {
        Model model = model();
        if (version != null && !version.equals(model.result().modelVersion()))
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Clustering snapshot changed. Refresh the cluster summary.");
        if (clusterId < 0 || clusterId >= model.result().effectiveClusters())
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Cluster not found.");
        List<TradeProfile> result = new ArrayList<>();
        for (int i = 0; i < model.profiles().size(); i++)
            if (model.labels()[i] == clusterId) result.add(model.profiles().get(i));
        return List.copyOf(result);
    }

    static Model fit(List<Map<String, Object>> documents, List<Map<String, Object>> exceptions, int requestedK, Instant now) {
        List<TradeProfile> profiles = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        var byTrade = exceptions.stream().collect(Collectors.groupingBy(e -> text(e, "tradeId")));
        for (var doc : documents) {
            String id = text(doc, "tradeId"); var detail = object(doc.get("tradeDetails"));
            if (id.isBlank() || detail.isEmpty() || !seen.add(id)) continue;
            var economics = object(detail.get("economics")); var terms = object(detail.get("nonEconomicTerms"));
            Double amount = number(economics.get("notionalAmount"));
            if (amount != null && amount <= 0) amount = null;
            String currency = text(economics, "notionalCurrency").toUpperCase(Locale.ROOT);
            String product = text(doc, "productType").toUpperCase(Locale.ROOT);
            String country = text(terms, "jurisdiction").toUpperCase(Locale.ROOT);
            String status = text(doc, "status");
            Instant received = instant(doc.get("receivedAt")), updated = instant(doc.get("updatedAt"));
            Double duration = null, age = null;
            if ("CONFIRMED".equals(status) && received != null && updated != null && !updated.isBefore(received))
                duration = hours(received, updated);
            if (!"CONFIRMED".equals(status) && received != null && !received.isAfter(now)) age = hours(received, now);
            var issues = byTrade.getOrDefault(id, List.of());
            profiles.add(new TradeProfile(id, product.isBlank() ? "UNKNOWN" : product,
                    currency.isBlank() ? "UNKNOWN" : currency, country.isBlank() ? "UNKNOWN" : country,
                    status, amount, duration, age, issues.size(), (int) issues.stream().filter(AnalyticsData::unresolved).count(), received));
        }
        profiles.sort(Comparator.comparing(TradeProfile::tradeId));
        List<TradeProfile> rows = List.copyOf(profiles);
        List<String> featureNames = new ArrayList<>(List.of("logAmountWithinCurrency", "logCompletedProcessingHours",
                "logPendingAgeHours", "logExceptionCount", "openExceptionFlag", "amountMissing", "completedDurationMissing", "pendingAgeMissing"));
        for (String field : List.of("product", "currency", "jurisdiction"))
            rows.stream().map(t -> category(t, field)).distinct().sorted().forEach(value -> featureNames.add(field + "=" + value));
        int n = rows.size(), dimensions = featureNames.size();
        double[][] vectors = new double[n][dimensions];
        for (int i = 0; i < n; i++) {
            var t = rows.get(i);
            vectors[i][0] = log(t.amount()); vectors[i][1] = log(t.processingHours()); vectors[i][2] = log(t.pendingHours());
            vectors[i][3] = Math.log1p(t.exceptionCount()); vectors[i][4] = t.openExceptions() > 0 ? 1 : 0;
            vectors[i][5] = t.amount() == null ? 1 : 0;
            vectors[i][6] = t.processingHours() == null ? 1 : 0;
            vectors[i][7] = t.pendingHours() == null ? 1 : 0;
            for (int j = 8; j < dimensions; j++) {
                String name = featureNames.get(j); int split = name.indexOf('=');
                vectors[i][j] = category(t, name.substring(0, split)).equals(name.substring(split + 1)) ? 0.7 : 0;
            }
        }
        // No exchange rates assumed: log amounts standardized separately within each currency.
        for (String currency : rows.stream().map(TradeProfile::currency).distinct().toList()) {
            List<Integer> indices = new ArrayList<>();
            for (int i = 0; i < n; i++) if (rows.get(i).currency().equals(currency)) indices.add(i);
            normalize(vectors, 0, indices);
        }
        List<Integer> all = new ArrayList<>(); for (int i = 0; i < n; i++) all.add(i);
        for (int j = 1; j < 4; j++) normalize(vectors, j, all);

        List<double[]> centers = new ArrayList<>();
        if (n >= 3) {
            centers.add(vectors[0].clone());
            while (centers.size() < Math.min(requestedK, n)) {
                int farthest = 0; double largest = 0;
                for (int i = 0; i < n; i++) {
                    double distance = nearestDistance(vectors[i], centers);
                    if (distance > largest) { largest = distance; farthest = i; }
                }
                if (largest < 1e-12) break;
                centers.add(vectors[farthest].clone());
            }
        }
        int k = centers.size(), iterations = 0; int[] labels = new int[n]; Arrays.fill(labels, -1);
        for (; k > 0 && iterations < 100; iterations++) {
            boolean changed = false;
            for (int i = 0; i < n; i++) {
                int label = 0;
                for (int c = 1; c < k; c++)
                    if (distance(vectors[i], centers.get(c)) < distance(vectors[i], centers.get(label))) label = c;
                if (labels[i] != label) { changed = true; labels[i] = label; }
            }
            double[][] sums = new double[k][dimensions]; int[] counts = new int[k];
            for (int i = 0; i < n; i++) {
                counts[labels[i]]++;
                for (int j = 0; j < dimensions; j++) sums[labels[i]][j] += vectors[i][j];
            }
            for (int c = 0; c < k; c++) if (counts[c] > 0) {
                for (int j = 0; j < dimensions; j++) sums[c][j] /= counts[c];
                centers.set(c, sums[c]);
            }
            if (!changed) { iterations++; break; }
        }
        // Remove any empty clusters after convergence instead of exposing phantom groups.
        int[] remap = new int[k]; Arrays.fill(remap, -1);
        for (int label : labels) if (label >= 0) remap[label] = 0;
        List<double[]> nonempty = new ArrayList<>();
        for (int c = 0; c < k; c++) if (remap[c] == 0) {
            remap[c] = nonempty.size(); nonempty.add(centers.get(c));
        }
        for (int i = 0; i < n; i++) if (labels[i] >= 0) labels[i] = remap[labels[i]];
        centers = nonempty; k = centers.size();
        List<Assignment> assignments = new ArrayList<>();
        for (int i = 0; i < n && k > 0; i++)
            assignments.add(new Assignment(rows.get(i).tradeId(), labels[i], Math.sqrt(distance(vectors[i], centers.get(labels[i])))));
        List<ClusterSummary> summaries = new ArrayList<>();
        for (int c = 0; c < k; c++) {
            int cluster = c; List<TradeProfile> members = new ArrayList<>();
            for (int i = 0; i < n; i++) if (labels[i] == c) members.add(rows.get(i));
            if (members.isEmpty()) continue;
            Map<String, CurrencyStats> amounts = new TreeMap<>();
            members.stream().filter(t -> t.amount() != null).collect(Collectors.groupingBy(TradeProfile::currency))
                    .forEach((currency, group) -> {
                        var stats = group.stream().mapToDouble(TradeProfile::amount).summaryStatistics();
                        amounts.put(currency, new CurrencyStats(group.size(), group.stream().mapToDouble(t -> t.amount() / group.size()).sum(), stats.getMin(), stats.getMax()));
                    });
            int affected = (int) members.stream().filter(t -> t.exceptionCount() > 0).count();
            int open = members.stream().mapToInt(TradeProfile::openExceptions).sum();
            Double completed = average(members.stream().map(TradeProfile::processingHours).toList());
            Double pending = average(members.stream().map(TradeProfile::pendingHours).toList());
            var products = members.stream().collect(Collectors.groupingBy(TradeProfile::productType, TreeMap::new, Collectors.counting()));
            List<String> characteristics = new ArrayList<>();
            characteristics.add(affected + " of " + members.size() + " trades have recorded exceptions; " + open + " unresolved exceptions.");
            if (completed != null) characteristics.add(String.format(Locale.ROOT, "Mean completed processing duration: %.2f hours.", completed));
            if (pending != null) characteristics.add(String.format(Locale.ROOT, "Mean unconfirmed trade age: %.2f hours (not a predicted delay).", pending));
            characteristics.add("Products: " + String.join(", ", products.keySet()) + ". Values reported separately by currency.");
            var representatives = assignments.stream().filter(a -> a.clusterId() == cluster)
                    .sorted(Comparator.comparingDouble(Assignment::distanceToCentroid).thenComparing(Assignment::tradeId))
                    .limit(3).map(Assignment::tradeId).toList();
            summaries.add(new ClusterSummary(c, members.size(), Map.copyOf(amounts), completed, pending, affected, open,
                    Map.copyOf(products), List.copyOf(characteristics), representatives));
        }
        String message = n < 3 ? "At least three eligible trade records are needed for clustering."
                : k < requestedK ? "Cluster count reduced to the number of distinct usable observations."
                : "Clusters reflect current data; labels are snapshot-local and do not imply risk ratings.";
        var result = new Result(UUID.randomUUID().toString(), now, requestedK, k, documents.size(), n,
                documents.size() - n, iterations, List.copyOf(featureNames), List.copyOf(summaries), List.copyOf(assignments), message);
        return new Model(result, rows, List.copyOf(exceptions), vectors, labels);
    }
    static double distance(double[] a, double[] b) {
        double total = 0; for (int i = 0; i < a.length; i++) { double d = a[i] - b[i]; total += d * d; } return total;
    }
    private static double nearestDistance(double[] row, List<double[]> centers) {
        return centers.stream().mapToDouble(c -> distance(row, c)).min().orElse(0);
    }
    private static double hours(Instant start, Instant end) { return Duration.between(start, end).toSeconds() / 3600.0; }
    private static double log(Double value) { return value == null ? Double.NaN : Math.log1p(value); }
    private static String category(TradeProfile t, String field) {
        return switch (field) { case "product" -> t.productType(); case "currency" -> t.currency(); default -> t.jurisdiction(); };
    }
    private static Double average(List<Double> values) {
        var result = values.stream().filter(Objects::nonNull).mapToDouble(Double::doubleValue).average();
        return result.isPresent() ? result.getAsDouble() : null;
    }
    private static void normalize(double[][] rows, int column, List<Integer> indices) {
        double[] values = indices.stream().mapToDouble(i -> rows[i][column]).filter(Double::isFinite).sorted().toArray();
        double median = quantile(values, 0.5), lower = quantile(values, 0.05), upper = quantile(values, 0.95);
        double mean = 0;
        for (int i : indices) {
            rows[i][column] = Math.max(lower, Math.min(upper, Double.isFinite(rows[i][column]) ? rows[i][column] : median));
            mean += rows[i][column];
        }
        mean /= Math.max(1, indices.size()); double variance = 0;
        for (int i : indices) variance += Math.pow(rows[i][column] - mean, 2);
        double scale = Math.sqrt(variance / Math.max(1, indices.size()));
        for (int i : indices) rows[i][column] = scale < 1e-9 ? 0 : Math.max(-3, Math.min(3, (rows[i][column] - mean) / scale));
    }
    static double quantile(double[] sorted, double q) {
        if (sorted.length == 0) return 0;
        double position = (sorted.length - 1) * q; int lo = (int) position;
        return sorted[lo] + (sorted[Math.min(lo + 1, sorted.length - 1)] - sorted[lo]) * (position - lo);
    }
}
