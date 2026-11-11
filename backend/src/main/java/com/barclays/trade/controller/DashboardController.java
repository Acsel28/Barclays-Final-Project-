package com.barclays.trade.controller;

import com.barclays.trade.dto.response.ApiResponse;
import com.barclays.trade.service.DashboardService;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/dashboard")
public class DashboardController {
    private final DashboardService dashboardService;

    private final com.barclays.trade.service.QueryService queries;

    public DashboardController(DashboardService dashboardService, com.barclays.trade.service.QueryService queries) {
        this.dashboardService = dashboardService;
        this.queries = queries;
    }

    @GetMapping("/analytics")
    public ApiResponse<?> analytics() { return ApiResponse.success("Trade analytics.", queries.tradeAnalytics()); }

    @GetMapping("/summary")
    public ApiResponse<?> summary() {
        return ApiResponse.success("Dashboard summary retrieved.", dashboardService.summary());
    }
}
