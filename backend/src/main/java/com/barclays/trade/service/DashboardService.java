package com.barclays.trade.service;

import com.barclays.trade.dto.response.DashboardSummaryResponse;
import com.barclays.trade.repository.TradeRepository;
import org.springframework.stereotype.Service;
import java.util.List;
import java.util.Map;

@Service
public class DashboardService {
    private final TradeRepository tradeRepository;

    public DashboardService(TradeRepository tradeRepository) {
        this.tradeRepository = tradeRepository;
    }

    public DashboardSummaryResponse summary() {
        List<Map<String, Object>> trades = tradeRepository.findAll();
        long total = trades.size();
        long confirmed = trades.stream().filter(t -> "CONFIRMED".equals(String.valueOf(t.get("status")))).count();
        long exceptions = trades.stream().filter(t -> "EXCEPTION".equals(String.valueOf(t.get("status")))).count();
        double stpRate = total == 0 ? 0.0 : (confirmed * 100.0 / total);
        return new DashboardSummaryResponse(total, confirmed, exceptions, Math.round(stpRate * 100.0) / 100.0);
    }
}
