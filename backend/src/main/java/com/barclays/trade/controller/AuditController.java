package com.barclays.trade.controller;

import com.barclays.trade.dto.response.ApiResponse;
import com.barclays.trade.repository.AuditRepository;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/audit")
public class AuditController {
    private final AuditRepository repository;

    public AuditController(AuditRepository repository) {
        this.repository = repository;
    }

    @GetMapping
    public ApiResponse<?> getAll() {
        return ApiResponse.success("Audit events retrieved.", repository.findAll());
    }

    @GetMapping("/{tradeId}")
    public ApiResponse<?> getByTradeId(@PathVariable String tradeId) {
        var events = repository.findAll().stream()
                .filter(event -> tradeId.equals(String.valueOf(event.get("tradeId"))))
                .toList();
        return ApiResponse.success("Trade audit history retrieved.", events);
    }
}
