package com.barclays.trade.controller;

import com.barclays.trade.dto.response.ApiResponse;
import com.barclays.trade.repository.ExceptionRepository;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/exceptions")
public class ExceptionController {
    private final ExceptionRepository repository;

    public ExceptionController(ExceptionRepository repository) {
        this.repository = repository;
    }

    @GetMapping
    public ApiResponse<?> getAll() {
        return ApiResponse.success("Exceptions retrieved.", repository.findAll());
    }

    @GetMapping("/{exceptionId}")
    public ApiResponse<?> getById(@PathVariable String exceptionId) {
        return ApiResponse.success("Exception retrieved.", repository.findById(exceptionId));
    }
}
