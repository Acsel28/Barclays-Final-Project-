package com.barclays.trade;
import com.barclays.trade.dto.request.*;
import com.barclays.trade.enums.*;
import com.barclays.trade.model.*;
import com.barclays.trade.repository.*;
import com.barclays.trade.service.WorkflowService;
import org.junit.jupiter.api.Test;
import org.springframework.web.server.ResponseStatusException;
import java.time.Instant;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkflowServiceTests {
    final ExceptionRepository exceptions = mock(ExceptionRepository.class);
    final WorkItemRepository workItems = mock(WorkItemRepository.class);
    final AuditRepository audits = mock(AuditRepository.class);
    final WorkflowService service = new WorkflowService(exceptions, workItems, audits);
    @Test void persistsExceptionStatusNotesAndAudit() {
        TradeException item = new TradeException(); item.setTradeId("T"); item.setStatus(ExceptionStatus.OPEN); item.setRev("1-original");
        when(exceptions.findById("E")).thenReturn(item);
        when(exceptions.save(item)).thenReturn(item);
        service.updateException("E", new StatusUpdateRequest("IN_PROGRESS", "Investigating"));
        assertEquals(ExceptionStatus.IN_PROGRESS, item.getStatus());
        assertEquals("Investigating", item.getNotes()); assertEquals("1-original", item.getRev());
        assertNotNull(item.getUpdatedAt()); verify(exceptions).save(item); verify(audits).save(any(AuditEvent.class));
    }
    @Test void rejectsSkippingInvestigationAndUnsupportedReviewStatus() {
        TradeException item = new TradeException(); item.setStatus(ExceptionStatus.OPEN);
        when(exceptions.findById("E")).thenReturn(item);
        assertEquals(409, assertThrows(ResponseStatusException.class, () -> service.updateException("E", new StatusUpdateRequest("CLOSED", null))).getStatusCode().value());
        assertEquals(400, assertThrows(ResponseStatusException.class, () -> service.updateException("E", new StatusUpdateRequest("PENDING_REVIEW", null))).getStatusCode().value());
        verify(exceptions, never()).save(any()); verifyNoInteractions(audits);
    }
    @Test void retainsExistingCommentsAndPersistsNewComment() {
        WorkItem item = new WorkItem(); item.setTradeId("T");
        item.setComments(List.of(new WorkItem.Comment("C1","Alice","First", Instant.now())));
        when(workItems.findById("W")).thenReturn(item); when(workItems.save(item)).thenReturn(item);
        service.comment("W", new CommentRequest(" Second ", "Bob"));
        assertEquals(2,item.getComments().size()); assertEquals("Second",item.getComments().get(1).content());
        verify(workItems).save(item); verify(audits).save(any(AuditEvent.class));
    }
    @Test void recordsResolutionAndPreventsReopeningClosedWorkItem() {
        WorkItem item = new WorkItem(); item.setTradeId("T"); item.setStatus("IN_PROGRESS");
        when(workItems.findById("W")).thenReturn(item); when(workItems.save(item)).thenReturn(item);
        service.updateWorkItem("W", new StatusUpdateRequest("RESOLVED","Corrected reference data"));
        assertNotNull(item.getResolvedAt()); assertEquals("Corrected reference data",item.getResolution());
        var resolvedAt = item.getResolvedAt();
        service.updateWorkItem("W", new StatusUpdateRequest("CLOSED",null));
        assertEquals(resolvedAt, item.getResolvedAt());
        assertThrows(ResponseStatusException.class, () -> service.updateWorkItem("W", new StatusUpdateRequest("OPEN",null)));
    }
    @Test void failedDatabaseSaveDoesNotProduceSuccessAudit() {
        WorkItem item = new WorkItem(); item.setTradeId("T");
        when(workItems.findById("W")).thenReturn(item);
        when(workItems.save(item)).thenThrow(new IllegalStateException("Database unavailable"));
        assertThrows(IllegalStateException.class, () -> service.comment("W",new CommentRequest("Comment","Analyst")));
        verifyNoInteractions(audits);
    }
}
