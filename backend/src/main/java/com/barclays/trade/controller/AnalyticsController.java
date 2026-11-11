package com.barclays.trade.controller;

import com.barclays.trade.dto.response.ApiResponse;
import com.barclays.trade.service.*;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/analytics")
public class AnalyticsController {
    private final ClusteringService clustering;
    private final RecommendationService recommendations;
    public AnalyticsController(ClusteringService clustering, RecommendationService recommendations) {
        this.clustering=clustering; this.recommendations=recommendations;
    }
    @GetMapping("/clusters")
    public ApiResponse<?> clusters() {return ApiResponse.success("Clustering snapshot.",clustering.summary());}
    @PostMapping("/clusters/refresh")
    public ApiResponse<?> refresh(@RequestParam(required=false) Integer k) {
        return ApiResponse.success("Clustering refreshed.",clustering.refresh(k));
    }
    @GetMapping("/clusters/{id}/trades")
    public ApiResponse<?> members(@PathVariable int id,@RequestParam(required=false) String modelVersion,
            @RequestParam(defaultValue="0") int page,@RequestParam(defaultValue="20") int size) {
        return ApiResponse.success("Cluster members.",QueryService.page(clustering.members(id,modelVersion),page,size));
    }
    @GetMapping("/trades/{tradeId}/cluster")
    public ApiResponse<?> tradeCluster(@PathVariable String tradeId) {
        return ApiResponse.success("Trade cluster.",clustering.tradeCluster(tradeId));
    }
    @GetMapping("/recommendations")
    public ApiResponse<?> recommendations(@RequestParam(required=false) String tradeId,@RequestParam(required=false) String type,
            @RequestParam(required=false) String priority,@RequestParam(defaultValue="0") int page,@RequestParam(defaultValue="20") int size) {
        return ApiResponse.success("Ranked recommendations.",QueryService.page(recommendations.list(tradeId,type,priority),page,size));
    }
    @GetMapping("/recommendations/summary")
    public ApiResponse<?> recommendationSummary() {
        var result=recommendations.summary();
        return ApiResponse.success("Recommendation statistics.",java.util.Map.of("modelVersion",result.modelVersion(),
                "computedAt",result.computedAt(),"total",result.recommendations().size(),"byType",result.byType(),
                "byPriority",result.byPriority(),"scoreMeaning",result.scoreMeaning()));
    }
    @GetMapping("/trades/{tradeId}/similar")
    public ApiResponse<?> similar(@PathVariable String tradeId,@RequestParam(defaultValue="5") int limit) {
        return ApiResponse.success("Similar historical trades.",recommendations.similar(tradeId,limit));
    }
}
