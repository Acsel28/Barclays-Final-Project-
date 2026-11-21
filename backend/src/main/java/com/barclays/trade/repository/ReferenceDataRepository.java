package com.barclays.trade.repository;

import com.barclays.trade.model.CouchDocument;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.springframework.stereotype.Repository;
import org.springframework.web.client.RestClientResponseException;
import tools.jackson.databind.ObjectMapper;

@Repository
public class ReferenceDataRepository {
    private final CouchDbRepository couchDb;
    private final ObjectMapper mapper;

    public ReferenceDataRepository(CouchDbRepository couchDb, ObjectMapper mapper) {
        this.couchDb = couchDb;
        this.mapper = mapper;
    }

    public Reference findById(String id) {
        if (id == null || id.isBlank()) return null;
        try {
            return couchDb.findById("reference_data", id, Reference.class);
        } catch (RestClientResponseException error) {
            if (error.getStatusCode().value() == 404) {
                String reason = mapper.readTree(error.getResponseBodyAsString()).path("reason").asText();
                if ("missing".equals(reason) || "deleted".equals(reason)) return null;
            }
            throw error; // Missing database, authentication and connection failures are not missing references.
        }
    }

    public static class Reference extends CouchDocument {
        @JsonProperty("document_type") private String documentType;
        @JsonProperty("product_type") private String productType;
        private boolean active;
        public String getDocumentType() { return documentType; }
        public void setDocumentType(String value) { documentType = value; }
        public String getProductType() { return productType; }
        public void setProductType(String value) { productType = value; }
        public boolean isActive() { return active; }
        public void setActive(boolean value) { active = value; }
    }
}
