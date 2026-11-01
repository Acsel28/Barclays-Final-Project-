package com.barclays.trade.controller;

import com.barclays.trade.dto.response.ApiResponse;
import com.barclays.trade.repository.ConfirmationRepository;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/confirmations")
public class ConfirmationController {
    private final ConfirmationRepository repository;

    public ConfirmationController(ConfirmationRepository repository) {
        this.repository = repository;
    }

    @GetMapping
    public ApiResponse<?> getAll() {
        return ApiResponse.success("Confirmations retrieved.", repository.findAll());
    }

    @GetMapping("/{confirmationId}")
    public ApiResponse<?> getById(@PathVariable String confirmationId) {
        return ApiResponse.success("Confirmation retrieved.", repository.findById(confirmationId));
    }
}
