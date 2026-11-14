package com.barclays.trade.service;

import com.barclays.trade.enums.ExceptionCategory;
import com.barclays.trade.enums.Priority;
import com.barclays.trade.model.TradeException;
import com.barclays.trade.model.WorkItem;
import com.barclays.trade.repository.ExceptionRepository;
import com.barclays.trade.repository.WorkItemRepository;
import org.junit.jupiter.api.Test;
import org.springframework.web.client.HttpClientErrorException;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class ExceptionPipelineBusinessTests {
    @Test void classificationReusesExistingRuleAndPersistsOnlyClassificationFields() {
        var repository = mock(ExceptionRepository.class);
        TradeException exception = exception();
        when(repository.findOptionalById("EXC-TRD-1-1-BUSINESS_RULE_FAILURE")).thenReturn(exception);
        when(repository.save(any())).thenAnswer(call -> call.getArgument(0));
        ExceptionService service = new ExceptionService(repository);

        TradeException classified = service.classifyForKafka(exception.getExceptionId(), exception.getTradeId(), 1,
                "RULE", "original details", "hash", 3, () -> true);

        assertThat(classified.getCategory()).isEqualTo(ExceptionCategory.COMPLIANCE_REVIEW);
        assertThat(classified.getSourceReasonCode()).isEqualTo("RULE");
        assertThat(classified.getSourceDetails()).isEqualTo("original details");
        assertThat(classified.getOwnerQueue()).isEqualTo("OPERATIONS_REVIEW");
        assertThat(classified.getPriority()).isEqualTo(Priority.HIGH);
        assertThat(classified.getEvidence()).containsExactly("Compliance review flag requires assessment");
        assertThat(classified.getClassificationFencingToken()).isEqualTo(3L);
        verify(repository).save(exception);
    }

    @Test void staleClassificationClaimCannotSaveException() {
        var repository = mock(ExceptionRepository.class);
        when(repository.findOptionalById(anyString())).thenReturn(exception());
        ExceptionService service = new ExceptionService(repository);

        assertThatThrownBy(() -> service.classifyForKafka("EXC-TRD-1-1-BUSINESS_RULE_FAILURE", "TRD-1", 1,
                "RULE", "details", "hash", 1, () -> false)).isInstanceOf(TransientIngestionException.class);

        verify(repository, never()).save(any());
    }

    @Test void classificationReReadsLatestRevisionAndRevalidatesAfter409() {
        var repository = mock(ExceptionRepository.class);
        TradeException stale = exception(); stale.setRev("1-old");
        TradeException latest = exception(); latest.setRev("2-current");
        when(repository.findOptionalById(anyString())).thenReturn(stale, latest);
        when(repository.save(any())).thenThrow(new HttpClientErrorException(org.springframework.http.HttpStatus.CONFLICT))
                .thenAnswer(call -> call.getArgument(0));

        new ExceptionService(repository).classifyForKafka(latest.getExceptionId(), "TRD-1", 1,
                "RULE", "details", "hash", 3, () -> true);

        org.mockito.ArgumentCaptor<TradeException> saves = org.mockito.ArgumentCaptor.forClass(TradeException.class);
        verify(repository, times(2)).save(saves.capture());
        assertThat(saves.getAllValues()).extracting(TradeException::getRev).containsExactly("1-old", "2-current");
    }

    @Test void recoveryReusesPersistedMatchingClassificationWithoutDuplicateExceptionWrite() {
        var repository = mock(ExceptionRepository.class);
        TradeException existing = exception();
        existing.setClassificationPayloadHash("hash");
        existing.setClassificationFencingToken(2L);
        existing.setSourceReasonCode("RULE");
        existing.setSourceDetails("details");
        existing.setOwnerQueue("OPERATIONS_REVIEW");
        existing.setRecommendedAction("Ask the compliance reviewer to assess the recorded flag. A review flag is not a confirmed violation.");
        existing.setPriority(Priority.HIGH);
        when(repository.findOptionalById(existing.getExceptionId())).thenReturn(existing);

        TradeException reconciled = new ExceptionService(repository).classifyForKafka(existing.getExceptionId(),
                "TRD-1", 1, "RULE", "details", "hash", 3, () -> true);

        assertThat(reconciled).isSameAs(existing);
        verify(repository, never()).save(any());
    }

    @Test void kafkaWorkItemUsesContractDeterministicIdAndPreservesExistingWorkItemFields() {
        var repository = mock(WorkItemRepository.class);
        when(repository.findOptionalById("WI-EXC-TRD-1-1-BUSINESS_RULE_FAILURE")).thenReturn(null);
        when(repository.save(any())).thenAnswer(call -> call.getArgument(0));
        WorkItemService service = new WorkItemService(repository);
        TradeException exception = exception();
        exception.setOwnerQueue("OPERATIONS_REVIEW");
        exception.setPriority(Priority.HIGH);

        WorkItem created = service.createForKafka(exception, "payload-hash", 2, () -> true);

        assertThat(created.getId()).isEqualTo("WI-EXC-TRD-1-1-BUSINESS_RULE_FAILURE");
        assertThat(created.getExceptionId()).isEqualTo(exception.getExceptionId());
        assertThat(created.getTradeId()).isEqualTo("TRD-1");
        assertThat(created.getOwnerQueue()).isEqualTo("OPERATIONS_REVIEW");
        assertThat(created.getPriority()).isEqualTo(Priority.HIGH);
        assertThat(created.getStatus()).isEqualTo("OPEN");
        assertThat(created.getLinkingFencingToken()).isEqualTo(2L);
    }

    @Test void existingWorkItemIsReconciledWithoutOverwritingUserState() {
        var repository = mock(WorkItemRepository.class);
        WorkItem existing = new WorkItem();
        existing.setId("WI-EXC-TRD-1-1-BUSINESS_RULE_FAILURE");
        existing.setWorkItemId(existing.getId());
        existing.setExceptionId("EXC-TRD-1-1-BUSINESS_RULE_FAILURE");
        existing.setTradeId("TRD-1");
        existing.setTitle("edited by an operator");
        existing.setStatus("IN_PROGRESS");
        existing.setAssignedTo("analyst-1");
        when(repository.findOptionalById(existing.getId())).thenReturn(existing);

        WorkItem result = new WorkItemService(repository).createForKafka(exception(), "payload-hash", 2, () -> true);

        assertThat(result.getTitle()).isEqualTo("edited by an operator");
        assertThat(result.getStatus()).isEqualTo("IN_PROGRESS");
        assertThat(result.getAssignedTo()).isEqualTo("analyst-1");
        verify(repository, never()).save(any());
    }

    @Test void workItemCreate409IsRereadAndReconciled() {
        var repository = mock(WorkItemRepository.class);
        WorkItem winner = new WorkItem();
        winner.setId("WI-EXC-TRD-1-1-BUSINESS_RULE_FAILURE");
        winner.setWorkItemId(winner.getId());
        winner.setExceptionId("EXC-TRD-1-1-BUSINESS_RULE_FAILURE");
        winner.setTradeId("TRD-1");
        when(repository.findOptionalById(winner.getId())).thenReturn(null, winner);
        when(repository.save(any())).thenThrow(new HttpClientErrorException(org.springframework.http.HttpStatus.CONFLICT));

        WorkItem result = new WorkItemService(repository).createForKafka(exception(), "payload-hash", 2, () -> true);

        assertThat(result).isSameAs(winner);
        verify(repository, times(1)).save(any());
    }

    private static TradeException exception() {
        TradeException exception = new TradeException();
        exception.setId("EXC-TRD-1-1-BUSINESS_RULE_FAILURE");
        exception.setExceptionId(exception.getId());
        exception.setTradeId("TRD-1");
        exception.setTradeVersion(1);
        exception.setCategory(ExceptionCategory.COMPLIANCE_REVIEW);
        exception.setDescription("Compliance review flag requires assessment");
        exception.setEvidence(List.of("Compliance review flag requires assessment"));
        return exception;
    }
}
