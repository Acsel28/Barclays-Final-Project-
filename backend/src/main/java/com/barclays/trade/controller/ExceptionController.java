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

    private final com.barclays.trade.service.QueryService queries;

    public ExceptionController(ExceptionRepository repository, WorkflowService workflow, com.barclays.trade.service.QueryService queries) {
        this.repository = repository;
        this.queries = queries;
        this.workflow = workflow;
    }

    @GetMapping
    public ApiResponse<?> getAll(@RequestParam java.util.Map<String,String> filters) {
        return ApiResponse.success("Exceptions retrieved.", queries.exceptions(filters));
    }

    @GetMapping("/summary")
    public ApiResponse<?> summary() { return ApiResponse.success("Exception statistics.", queries.exceptionSummary()); }

    @GetMapping("/{exceptionId}")
    public ApiResponse<?> getById(@PathVariable String exceptionId) {
        return ApiResponse.success("Exception retrieved.", repository.findById(exceptionId));
    }

    @PutMapping("/{id}/status")
    public ApiResponse<?> updateStatus(@PathVariable String id, @Valid @RequestBody StatusUpdateRequest request) {
        return ApiResponse.success("Status persisted.", workflow.updateException(id, request));
    }
}
