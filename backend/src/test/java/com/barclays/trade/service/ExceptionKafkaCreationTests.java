package com.barclays.trade.service;

import com.barclays.trade.enums.ExceptionCategory;
import com.barclays.trade.repository.ExceptionRepository;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class ExceptionKafkaCreationTests {
    @Test void createsDeterministicVersionedExceptionWhilePreservingInternalCategory() {
        var repository = mock(ExceptionRepository.class);
        when(repository.findOptionalById("EXC-TRD-9-2-MISSING_REFERENCE_DATA")).thenReturn(null);
        when(repository.save(any())).thenAnswer(call -> call.getArgument(0));
        var service = new ExceptionService(repository);

        var exception = service.createForKafka("TRD-9", 2, List.of("Counterparty reference missing"), 3L, "hash-1", () -> true);

        assertThat(exception.getExceptionId()).isEqualTo("EXC-TRD-9-2-MISSING_REFERENCE_DATA");
        assertThat(exception.getCategory()).isEqualTo(ExceptionCategory.MISSING_STATIC_REFERENCE_DATA);
        assertThat(exception.getTradeVersion()).isEqualTo(2);
        assertThat(exception.getFencingToken()).isEqualTo(3L);
        assertThat(exception.getEvidence()).containsExactly("Counterparty reference missing");
        assertThat(exception.getOwnerQueue()).isNull();
        assertThat(exception.getPriority()).isNull();
        assertThat(exception.getRecommendedAction()).isNull();
        verify(repository).save(any());
    }
}
