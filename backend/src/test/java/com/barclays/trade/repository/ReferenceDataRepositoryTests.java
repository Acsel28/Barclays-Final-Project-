package com.barclays.trade.repository;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.web.client.HttpClientErrorException;
import tools.jackson.databind.ObjectMapper;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class ReferenceDataRepositoryTests {
    @Test void missingDocumentIsDifferentFromMissingDatabase() {
        var couch = mock(CouchDbRepository.class);
        var repository = new ReferenceDataRepository(couch, new ObjectMapper());
        when(couch.findById("reference_data", "CP", ReferenceDataRepository.Reference.class))
                .thenThrow(notFound("missing"));
        assertThat(repository.findById("CP")).isNull();
        doThrow(notFound("Database does not exist.")).when(couch)
                .findById("reference_data", "CP", ReferenceDataRepository.Reference.class);
        assertThatThrownBy(() -> repository.findById("CP")).isInstanceOf(HttpClientErrorException.class);
        verify(couch, never()).findAll(anyString());
    }

    @Test void activeAndTypeAreReadFromExistingSnakeCaseSchema() {
        var mapper = new ObjectMapper();
        var ref = mapper.readValue("{\"_id\":\"CP\",\"document_type\":\"counterparty\",\"active\":true}",
                ReferenceDataRepository.Reference.class);
        assertThat(ref.getId()).isEqualTo("CP");
        assertThat(ref.getDocumentType()).isEqualTo("counterparty");
        assertThat(ref.isActive()).isTrue();
    }

    private HttpClientErrorException notFound(String reason) {
        return HttpClientErrorException.create(HttpStatus.NOT_FOUND, "not found", HttpHeaders.EMPTY,
                ("{\"error\":\"not_found\",\"reason\":\"" + reason + "\"}").getBytes(java.nio.charset.StandardCharsets.UTF_8),
                java.nio.charset.StandardCharsets.UTF_8);
    }
}
