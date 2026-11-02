package com.barclays.trade.controller;

import com.barclays.trade.dto.response.ApiResponse;
import com.barclays.trade.repository.ExceptionRepository;
import org.springframework.web.bind.annotation.*;
import com.barclays.trade.service.WorkflowService;
import com.barclays.trade.dto.request.StatusUpdateRequest;
import jakarta.validation.Valid;

@RestController
@RequestMapping("/api/v1/exceptions")
public class ExceptionController {
    private final ExceptionRepository repository;

    private final WorkflowService workflow;

    public ExceptionController(ExceptionRepository repository, WorkflowService workflow) {
        this.repository = repository;
        this.workflow = workflow;
    }

    @GetMapping
    public ApiResponse<?> getAll() {
        return ApiResponse.success("Exceptions retrieved.", repository.findAll());
    }

    @GetMapping("/{exceptionId}")
    public ApiResponse<?> getById(@PathVariable String exceptionId) {
        return ApiResponse.success("Exception retrieved.", repository.findById(exceptionId));
    }

    @PutMapping("/{id}/status")
    public ApiResponse<?> updateStatus(@PathVariable String id, @Valid @RequestBody StatusUpdateRequest request) {
        return ApiResponse.success("Status persisted.", workflow.updateException(id, request));
    }
}
