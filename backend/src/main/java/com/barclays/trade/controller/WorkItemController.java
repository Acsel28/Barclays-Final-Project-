package com.barclays.trade.controller;

import com.barclays.trade.dto.response.ApiResponse;
import com.barclays.trade.repository.WorkItemRepository;
import org.springframework.web.bind.annotation.*;
import com.barclays.trade.service.WorkflowService;
import com.barclays.trade.dto.request.StatusUpdateRequest;
import com.barclays.trade.dto.request.CommentRequest;
import jakarta.validation.Valid;

@RestController
@RequestMapping("/api/v1/work-items")
public class WorkItemController {
    private final WorkItemRepository repository;

    private final WorkflowService workflow;

    public WorkItemController(WorkItemRepository repository, WorkflowService workflow) {
        this.repository = repository;
        this.workflow = workflow;
    }

    @GetMapping
    public ApiResponse<?> getAll() {
        return ApiResponse.success("Work items retrieved.", repository.findAll());
    }

    @GetMapping("/{workItemId}")
    public ApiResponse<?> getById(@PathVariable String workItemId) {
        return ApiResponse.success("Work item retrieved.", repository.findById(workItemId));
    }

    @PutMapping("/{id}/status")
    public ApiResponse<?> updateStatus(@PathVariable String id, @Valid @RequestBody StatusUpdateRequest request) {
        return ApiResponse.success("Status persisted.", workflow.updateWorkItem(id, request));
    }

    @PostMapping("/{id}/comments")
    public ApiResponse<?> addComment(@PathVariable String id, @Valid @RequestBody CommentRequest request) {
        return ApiResponse.success("Comment persisted.", workflow.comment(id, request));
    }
}
