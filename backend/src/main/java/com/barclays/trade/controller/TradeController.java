package com.barclays.trade.controller;

import com.barclays.trade.dto.request.TradeRequest;
import com.barclays.trade.dto.response.ApiResponse;
import com.barclays.trade.dto.response.TradeProcessingResponse;
import com.barclays.trade.repository.TradeRepository;
import com.barclays.trade.service.TradeService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/trades")
public class TradeController {
    private final TradeService tradeService;
    private final TradeRepository tradeRepository;

    private final com.barclays.trade.service.QueryService queries;

    public TradeController(TradeService tradeService, TradeRepository tradeRepository, com.barclays.trade.service.QueryService queries) {
        this.tradeService = tradeService;
        this.queries = queries;
        this.tradeRepository = tradeRepository;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public ApiResponse<TradeProcessingResponse> submit(@Valid @RequestBody TradeRequest request) {
        return ApiResponse.success("Trade processed.", tradeService.process(request));
    }

    @GetMapping
    public ApiResponse<?> getAll(@RequestParam java.util.Map<String,String> filters) {
        return ApiResponse.success("Trades retrieved.", queries.trades(filters));
    }

    @GetMapping("/{tradeId}")
    public ApiResponse<?> getById(@PathVariable String tradeId) {
        return ApiResponse.success("Trade retrieved.", tradeRepository.findById(tradeId));
    }
}
