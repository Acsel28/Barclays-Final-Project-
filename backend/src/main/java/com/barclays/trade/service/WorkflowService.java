package com.barclays.trade.service;

import com.barclays.trade.dto.request.*;
import com.barclays.trade.enums.ExceptionStatus;
import com.barclays.trade.model.*;
import com.barclays.trade.repository.*;
import org.springframework.stereotype.Service;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import java.time.Instant;
import java.util.*;

@Service
public class WorkflowService {
    private final ExceptionRepository exceptions;
    private final WorkItemRepository workItems;
    private final AuditRepository audits;
    public WorkflowService(ExceptionRepository exceptions, WorkItemRepository workItems, AuditRepository audits) {
        this.exceptions = exceptions; this.workItems = workItems; this.audits = audits;
    }
    private void transition(String current, String next, boolean workItem) {
        Map<String, List<String>> allowed = new HashMap<>(Map.of(
            "OPEN", List.of("IN_PROGRESS"),
            "IN_PROGRESS", workItem ? List.of("OPEN", "PENDING_APPROVAL", "RESOLVED") : List.of("OPEN", "RESOLVED"),
            "RESOLVED", List.of("IN_PROGRESS", "CLOSED"),
            "CLOSED", List.of()));
        if (workItem) allowed.put("PENDING_APPROVAL", List.of("IN_PROGRESS", "RESOLVED"));
        if (!allowed.containsKey(next)) throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unsupported status: " + next);
        if (!current.equals(next) && !allowed.getOrDefault(current, List.of()).contains(next))
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Cannot change status from " + current + " to " + next);
    }
    public TradeException updateException(String id, StatusUpdateRequest request) {
        TradeException item = exceptions.findById(id);
        String before = item.getStatus().name();
        transition(before, request.status(), false);
        item.setStatus(ExceptionStatus.valueOf(request.status()));
        item.setUpdatedAt(Instant.now());
        if (request.notes() != null) item.setNotes(request.notes());
        item.setResolvedAt(List.of("RESOLVED", "CLOSED").contains(request.status())
                ? (item.getResolvedAt() == null ? Instant.now() : item.getResolvedAt()) : null);
        TradeException saved = exceptions.save(item);
        audit(item.getTradeId(), id, "EXCEPTION", "EXCEPTION_STATUS_UPDATED", before, request.status(), "Exception status updated.");
        return saved;
    }
    public WorkItem updateWorkItem(String id, StatusUpdateRequest request) {
        WorkItem item = workItems.findById(id);
        String before = item.getStatus();
        transition(before, request.status(), true);
        item.setStatus(request.status());
        item.setUpdatedAt(Instant.now());
        if (request.notes() != null) item.setResolution(request.notes());
        item.setResolvedAt(List.of("RESOLVED", "CLOSED").contains(request.status())
                ? (item.getResolvedAt() == null ? Instant.now() : item.getResolvedAt()) : null);
        WorkItem saved = workItems.save(item);
        audit(item.getTradeId(), id, "WORK_ITEM", "WORK_ITEM_STATUS_UPDATED", before, request.status(), "Work item status updated.");
        return saved;
    }
    public WorkItem comment(String id, CommentRequest request) {
        WorkItem item = workItems.findById(id);
        List<WorkItem.Comment> comments = new ArrayList<>(item.getComments() == null ? List.of() : item.getComments());
        comments.add(new WorkItem.Comment("CMT-" + UUID.randomUUID(), request.author().trim(), request.content().trim(), Instant.now()));
        item.setComments(comments); item.setUpdatedAt(Instant.now());
        WorkItem saved = workItems.save(item);
        audit(item.getTradeId(), id, "WORK_ITEM", "COMMENT_ADDED", item.getStatus(), item.getStatus(), "Comment added by " + request.author());
        return saved;
    }
    private void audit(String tradeId, String entityId, String entityType, String action, String before, String after, String details) {
        AuditEvent event = new AuditEvent();
        event.setId("AUD-" + UUID.randomUUID()); event.setAuditId(event.getId()); event.setTradeId(tradeId);
        event.setEntityId(entityId); event.setEntityType(entityType); event.setAction(action); event.setDetails(details);
        event.setTimestamp(Instant.now()); event.setPerformedBy("DEMO_ANALYST");
        event.setBefore(Map.of("status", before)); event.setAfter(Map.of("status", after));
        audits.save(event);
    }
}
