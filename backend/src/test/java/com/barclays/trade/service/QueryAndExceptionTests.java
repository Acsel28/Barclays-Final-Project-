package com.barclays.trade.service;

import com.barclays.trade.enums.*;
import com.barclays.trade.model.*;
import com.barclays.trade.repository.*;
import org.junit.jupiter.api.Test;
import org.springframework.web.server.ResponseStatusException;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class QueryAndExceptionTests {
    @Test void legacyListContractAndPagedTradeFiltersBothWork() throws Exception {
        var trades=mock(TradeRepository.class);var exceptions=mock(ExceptionRepository.class);
        var confirmations=mock(ConfirmationRepository.class);
        when(trades.findAll()).thenReturn(AnalyticsTests.seeds("trades"));
        when(confirmations.findAll()).thenReturn(AnalyticsTests.seeds("confirmations"));
        var service=new QueryService(trades,exceptions,confirmations);
        assertInstanceOf(List.class,service.trades(Map.of()));
        var page=(QueryService.Page<?>)service.trades(Map.of("productType","FX_OPTION","page","0","size","5","sortBy","notionalAmount","direction","asc"));
        assertEquals(24,page.totalElements());assertEquals(5,page.content().size());
        var pending=(QueryService.Page<?>)service.trades(Map.of("confirmationStatus","PENDING","page","0","size","100"));
        assertEquals(37,pending.totalElements());
        assertThrows(ResponseStatusException.class,()->service.trades(Map.of("sortBy","bad")));
        assertThrows(ResponseStatusException.class,()->service.trades(Map.of("tradeDateFrom","invalid")));
        assertThrows(ResponseStatusException.class,()->service.trades(Map.of("page","-1")));
    }
    @Test void taxonomyUsesSpecificEvidenceAndFlagsAreNotViolations() {
        assertEquals(ExceptionCategory.INVALID_TRADE_DATA,ExceptionService.classify(List.of("effectiveDate cannot be before tradeDate")).category());
        assertEquals(ExceptionCategory.CURRENCY_AMOUNT_DISCREPANCY,ExceptionService.classify(List.of("notional currency code is invalid")).category());
        assertEquals(ExceptionCategory.MISSING_ECONOMIC_DATA,ExceptionService.classify(List.of("strike is required for FX_OPTION")).category());
        var review=ExceptionService.classify(List.of("Compliance review flag from source"));
        assertEquals(ExceptionCategory.COMPLIANCE_REVIEW,review.category());assertTrue(review.action().contains("not a confirmed violation"));
        assertEquals(ExceptionCategory.TEMPLATE_ISSUE,ExceptionService.classify(List.of("No eligible confirmation template found")).category());
    }
    @Test void unresolvedSameEvidenceReusesExistingExceptionAndWorkItem() {
        var repository=mock(ExceptionRepository.class);
        var existing=new TradeException();existing.setExceptionId("E1");existing.setId("E1");
        when(repository.findAll()).thenReturn(List.of(Map.of("tradeId","T1","exceptionId","E1","status","OPEN","evidence",List.of("Strike is missing","Counterparty missing"))));
        when(repository.findById("E1")).thenReturn(existing);
        var service=new ExceptionService(repository);
        assertSame(existing,service.create("T1",List.of(" counterparty MISSING ","strike IS missing")));
        verify(repository,never()).save(any());
        var workRepository=mock(WorkItemRepository.class);var work=new WorkItem();work.setWorkItemId("W1");
        when(workRepository.findAll()).thenReturn(List.of(Map.of("exceptionId","E1","workItemId","W1")));
        when(workRepository.findById("W1")).thenReturn(work);
        assertSame(work,new WorkItemService(workRepository).createFor(existing));verify(workRepository,never()).save(any());
    }
    @Test void newIssueGetsDeterministicIdAndClosedHistoryAllowsNewOccurrence() {
        var repository=mock(ExceptionRepository.class);
        when(repository.findAll()).thenReturn(List.of());
        when(repository.save(any())).thenAnswer(inv->inv.getArgument(0));
        var service=new ExceptionService(repository);
        var first=service.create("T1",List.of("Strike is missing"));
        var repeat=service.create("T1",List.of(" strike IS missing "));
        assertEquals(first.getId(),repeat.getId());
        assertNotNull(first.getCreatedAt());assertNotNull(first.getUpdatedAt());
        when(repository.findAll()).thenReturn(List.of(Map.of("tradeId","T1","exceptionId",first.getId(),"status","CLOSED","evidence",List.of("Strike is missing"))));
        assertNotEquals(first.getId(),service.create("T1",List.of("Strike is missing")).getId());
    }
    @Test void exceptionSummaryAndFiltersUseExistingSeverityAndCategoryFields() throws Exception {
        var exceptions=mock(ExceptionRepository.class);when(exceptions.findAll()).thenReturn(AnalyticsTests.seeds("exceptions"));
        var service=new QueryService(mock(TradeRepository.class),exceptions,mock(ConfirmationRepository.class));
        assertEquals(36,service.exceptionSummary().get("total"));
        var page=(QueryService.Page<?>)service.exceptions(Map.of("category","PROCESSING_DELAY","page","0","size","20"));
        assertEquals(3,page.totalElements());
        assertThrows(ResponseStatusException.class,()->service.exceptions(Map.of("severity","UNKNOWN")));
    }
}
