package com.barclays.trade.service;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;
import static com.barclays.trade.service.AnalyticsData.*;

@Service
public class RecommendationService {
    public record Recommendation(String recommendationId, String tradeId, String type, String priority,
            String source, int relevanceScore, String action, String explanation, List<String> relatedTradeIds) {}
    public record SimilarTrade(String tradeId, double similarityScore, String status,
            List<String> recordedResolutionNotes) {}
    public record Result(String modelVersion, Instant computedAt, String scoreMeaning,
            List<Recommendation> recommendations, Map<String, Long> byType, Map<String, Long> byPriority) {}
    private final ClusteringService clustering;
    private volatile Result cached;
    public RecommendationService(ClusteringService clustering) { this.clustering = clustering; }

    public Result summary() {
        var model = clustering.model();
        Result result = cached;
        if (result == null || !result.modelVersion().equals(model.result().modelVersion())) {
            synchronized (this) {
                result = cached;
                if (result == null || !result.modelVersion().equals(model.result().modelVersion())) cached = compute(model);
                result = cached;
            }
        }
        return result;
    }

    public List<Recommendation> list(String tradeId, String type, String priority) {
        if (priority != null && !Set.of("LOW","MEDIUM","HIGH","CRITICAL").contains(priority))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid priority.");
        Result result = summary();
        if (tradeId != null) requireTrade(clustering.model(), tradeId);
        if (type != null && !Set.of("EXCEPTION_REVIEW", "RECURRING_EXCEPTION", "PENDING_AGE",
                "UNUSUAL_VALUE", "MISSING_INFORMATION", "SIMILAR_RESOLUTION", "CLUSTER_PATTERN").contains(type))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid recommendation type.");
        return result.recommendations().stream().filter(r -> tradeId == null || r.tradeId().equals(tradeId))
                .filter(r -> type == null || r.type().equals(type)).filter(r -> priority == null || r.priority().equals(priority)).toList();
    }

    public List<SimilarTrade> similar(String tradeId, int limit) {
        if (limit < 1 || limit > 20) throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Similar trade limit must be 1 to 20.");
        return similar(clustering.model(), tradeId, limit);
    }
    private static int requireTrade(ClusteringService.Model model, String id) {
        for (int i = 0; i < model.profiles().size(); i++) if (model.profiles().get(i).tradeId().equals(id)) return i;
        throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Trade is absent or has insufficient analytics fields.");
    }
    private static List<SimilarTrade> similar(ClusteringService.Model model, String id, int limit) {
        int index = requireTrade(model, id);
        if (model.result().effectiveClusters() == 0) return List.of();
        var subject = model.profiles().get(index);
        List<SimilarTrade> matches = new ArrayList<>();
        for (int i = 0; i < model.profiles().size(); i++) {
            var candidate = model.profiles().get(i);
            // Historical means received earlier; matching product/currency avoids false cross-product advice.
            if (i == index || subject.receivedAt() == null || candidate.receivedAt() == null
                    || !candidate.receivedAt().isBefore(subject.receivedAt())
                    || !subject.productType().equals(candidate.productType())
                    || !subject.currency().equals(candidate.currency())) continue;
            double score = 1 / (1 + Math.sqrt(ClusteringService.distance(model.vectors()[index], model.vectors()[i])));
            var notes = model.exceptions().stream().filter(e -> candidate.tradeId().equals(text(e,"tradeId")))
                    .filter(e -> !unresolved(e) && !text(e,"notes").isBlank()).map(e -> text(e,"notes")).toList();
            matches.add(new SimilarTrade(candidate.tradeId(), score, candidate.status(), notes));
        }
        return matches.stream().sorted(Comparator.comparingDouble(SimilarTrade::similarityScore).reversed()
                .thenComparing(SimilarTrade::tradeId)).limit(limit).toList();
    }

    static Result compute(ClusteringService.Model model) {
        List<Recommendation> results = new ArrayList<>();
        var unresolvedByCategory = model.exceptions().stream().filter(AnalyticsData::unresolved)
                .collect(Collectors.groupingBy(e -> text(e,"category"), Collectors.counting()));
        for (var t : model.profiles()) {
            var issues = model.exceptions().stream().filter(e -> t.tradeId().equals(text(e,"tradeId")) && unresolved(e)).toList();
            if (!issues.isEmpty()) {
                String priority = issues.stream().map(e -> text(e,"priority")).max(Comparator.comparingInt(RecommendationService::priorityRank)).orElse("MEDIUM");
                var first = issues.get(0);
                add(results,t.tradeId(),"EXCEPTION_REVIEW",priority,"BUSINESS_RULE",60 + priorityRank(priority)*8,
                        text(first,"recommendedAction").isBlank() ? "Investigate the unresolved exception." : text(first,"recommendedAction"),
                        issues.size() + " unresolved exception(s), with highest recorded priority " + priority + ".",List.of());
                for (String category : issues.stream().map(e -> text(e,"category")).distinct().sorted().toList()) {
                    long count = unresolvedByCategory.getOrDefault(category,0L);
                    if (count >= 3) add(results,t.tradeId(),"RECURRING_EXCEPTION","MEDIUM","BUSINESS_RULE",65,
                            "Review the recurring " + category.replace('_',' ') + " issue with its owner queue.",
                            count + " unresolved exceptions share this category across the snapshot. Address the common cause before closing records.",List.of());
                }
            }
            if (t.pendingHours() != null && t.pendingHours() >= 24 && !"CONFIRMED".equals(t.status())) {
                add(results,t.tradeId(),"PENDING_AGE",t.pendingHours() >= 120 ? "HIGH" : "MEDIUM","BUSINESS_RULE",
                        t.pendingHours() >= 120 ? 85 : 70,"Review the ageing unconfirmed trade.",
                        String.format(Locale.ROOT,"Trade has been unconfirmed for %.1f hours since receipt. This is observed age, not a predicted settlement failure.",t.pendingHours()),List.of());
            }
            if (t.amount() == null || t.currency().equals("UNKNOWN") || t.productType().equals("UNKNOWN"))
                add(results,t.tradeId(),"MISSING_INFORMATION","HIGH","BUSINESS_RULE",80,"Verify missing economics or product information.",
                        "At least one of notional amount, currency or product is unavailable. No missing values are treated as verified data.",List.of());
            double[] peers = model.profiles().stream().filter(p -> p.currency().equals(t.currency()) && p.amount()!=null)
                    .mapToDouble(ClusteringService.TradeProfile::amount).sorted().toArray();
            if (peers.length >= 5 && t.amount()!=null && t.amount() > ClusteringService.quantile(peers,0.90)
                    && t.amount() > ClusteringService.quantile(peers,0.5)) {
                add(results,t.tradeId(),"UNUSUAL_VALUE","MEDIUM","DATA_DRIVEN",68,"Review a comparatively large trade value.",
                        "Notional exceeds the 90th percentile of "+peers.length+" recorded "+t.currency()+" trades. Amounts in other currencies were not compared. This is not evidence of fraud.",List.of());
            }
            if (model.result().effectiveClusters() > 0) {
                int index = requireTrade(model,t.tradeId());
                var group = model.result().clusters().stream().filter(c -> c.clusterId()==model.labels()[index]).findFirst().orElse(null);
                if (group != null && group.tradeCount() >= 3 && group.exceptionAffectedTrades()*2 >= group.tradeCount()
                        && t.openExceptions()>0) {
                    add(results,t.tradeId(),"CLUSTER_PATTERN","MEDIUM","CLUSTER_DERIVED",62,"Inspect common remediation needs in this trade's cluster.",
                            group.exceptionAffectedTrades()+" of "+group.tradeCount()+" trades in learned cluster "+group.clusterId()+" have exception history. This association is not a failure probability.",
                            group.representativeTradeIds().stream().filter(id -> !id.equals(t.tradeId())).toList());
                }
                if (!issues.isEmpty()) {
                    var currentCategories = issues.stream().map(e -> text(e,"category")).collect(Collectors.toSet());
                    // Only cite recorded resolutions for the same issue category.
                    for (var similar : similar(model,t.tradeId(),5)) {
                        var resolved = model.exceptions().stream().filter(e -> similar.tradeId().equals(text(e,"tradeId"))
                                && !unresolved(e) && currentCategories.contains(text(e,"category")) && !text(e,"notes").isBlank()).findFirst();
                        if (resolved.isPresent() && similar.similarityScore() >= 0.25) {
                            add(results,t.tradeId(),"SIMILAR_RESOLUTION","MEDIUM","SIMILARITY_DERIVED",
                                    (int)Math.round(50+30*similar.similarityScore()),"Review the recorded resolution for "+similar.tradeId()+".",
                                    "An earlier trade with the same product/currency and matching exception category has a recorded resolution: "+text(resolved.get(),"notes")
                                            +". Similarity is a distance score, not a success probability.",List.of(similar.tradeId()));
                            break;
                        }
                    }
                }
            }
        }
        results.sort(Comparator.comparingInt(Recommendation::relevanceScore).reversed()
                .thenComparing(Recommendation::tradeId).thenComparing(Recommendation::type));
        return new Result(model.result().modelVersion(),model.result().computedAt(),
                "Relevance scores (0-100) rank operational attention. Similarity scores are 1/(1+normalized distance). Neither is a calibrated probability.",
                List.copyOf(results),
                results.stream().collect(Collectors.groupingBy(Recommendation::type,TreeMap::new,Collectors.counting())),
                results.stream().collect(Collectors.groupingBy(Recommendation::priority,TreeMap::new,Collectors.counting())));
    }
    private static int priorityRank(String priority) {
        return switch(priority) {case "CRITICAL" -> 4; case "HIGH" -> 3; case "MEDIUM" -> 2; default -> 1;};
    }
    private static void add(List<Recommendation> list,String tradeId,String type,String priority,String source,
            int score,String action,String explanation,List<String> related) {
        list.add(new Recommendation(tradeId+":"+type+":"+Integer.toHexString(action.hashCode()),tradeId,type,priority,source,Math.min(100,score),action,explanation,List.copyOf(related)));
    }
}
