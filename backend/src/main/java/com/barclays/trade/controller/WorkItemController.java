package com.barclays.trade.controller;

import com.barclays.trade.dto.response.ApiResponse;
import com.barclays.trade.repository.WorkItemRepository;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/work-items")
public class WorkItemController {
    private final WorkItemRepository repository;

    public WorkItemController(WorkItemRepository repository) {
        this.repository = repository;
    }

    @GetMapping
    public ApiResponse<?> getAll() {
        return ApiResponse.success("Work items retrieved.", repository.findAll());
    }

    @GetMapping("/{workItemId}")
    public ApiResponse<?> getById(@PathVariable String workItemId) {
        return ApiResponse.success("Work item retrieved.", repository.findById(workItemId));
    }
}
