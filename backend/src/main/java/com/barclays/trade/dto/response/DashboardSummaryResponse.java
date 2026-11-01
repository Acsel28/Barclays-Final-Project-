package com.barclays.trade.dto.response;

public record DashboardSummaryResponse(
        long totalTrades,
        long confirmedTrades,
        long exceptionTrades,
        double stpRate
) {}
