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

    @Test void keyedLookupUsesOneRequestAndTreatsDeletedOrMissingReferencesAsAbsent() {
        var builder = org.springframework.web.client.RestClient.builder().baseUrl("http://couch.test");
        var server = org.springframework.test.web.client.MockRestServiceServer.bindTo(builder).build();
        server.expect(org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo("http://couch.test/reference_data/_all_docs?include_docs=true"))
                .andExpect(org.springframework.test.web.client.match.MockRestRequestMatchers.method(org.springframework.http.HttpMethod.POST))
                .andExpect(org.springframework.test.web.client.match.MockRestRequestMatchers.content().json("{\"keys\":[\"CP\",\"MISSING\",\"DELETED\"]}"))
                .andRespond(org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess(
                        "{\"rows\":[{\"doc\":{\"_id\":\"CP\",\"document_type\":\"counterparty\",\"active\":true}},"
                                + "{\"key\":\"MISSING\",\"error\":\"not_found\"},{\"key\":\"DELETED\",\"value\":{\"deleted\":true},\"doc\":null}]}",
                        org.springframework.http.MediaType.APPLICATION_JSON));
        var repository = new ReferenceDataRepository(new CouchDbRepository(builder.build()), new ObjectMapper());
        var found = repository.findByIds("CP", "MISSING", "DELETED", "CP", null);
        assertThat(found).containsOnlyKeys("CP"); assertThat(found.get("CP").isActive()).isTrue();
        server.verify();
    }

    @Test void keyedLookupPropagatesMissingDatabaseInsteadOfMisclassifyingTrades() {
        var builder = org.springframework.web.client.RestClient.builder().baseUrl("http://couch.test");
        var server = org.springframework.test.web.client.MockRestServiceServer.bindTo(builder).build();
        server.expect(org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo("http://couch.test/reference_data/_all_docs?include_docs=true"))
                .andRespond(org.springframework.test.web.client.response.MockRestResponseCreators.withStatus(HttpStatus.NOT_FOUND)
                        .body("{\"error\":\"not_found\",\"reason\":\"Database does not exist.\"}"));
        var repository = new ReferenceDataRepository(new CouchDbRepository(builder.build()), new ObjectMapper());
        assertThatThrownBy(() -> repository.findByIds("CP")).isInstanceOf(HttpClientErrorException.class);
        server.verify();
    }

    private HttpClientErrorException notFound(String reason) {
        return HttpClientErrorException.create(HttpStatus.NOT_FOUND, "not found", HttpHeaders.EMPTY,
                ("{\"error\":\"not_found\",\"reason\":\"" + reason + "\"}").getBytes(java.nio.charset.StandardCharsets.UTF_8),
                java.nio.charset.StandardCharsets.UTF_8);
    }
}
