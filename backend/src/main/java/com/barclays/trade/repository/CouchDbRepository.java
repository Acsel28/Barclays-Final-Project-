
package com.barclays.trade.repository;

import com.barclays.trade.model.CouchDocument;
import org.springframework.stereotype.Repository;
import org.springframework.web.client.RestClient;

import java.util.List;
import java.util.Map;

@Repository
public class CouchDbRepository {

    private final RestClient client;

    public CouchDbRepository(RestClient couchDbRestClient) {
        this.client = couchDbRestClient;
    }

    // Create or update a CouchDB document
    public <T extends CouchDocument> T save(
            String database,
            T document,
            Class<T> type) {

        if (document.getId() == null || document.getId().isBlank()) {
            throw new IllegalArgumentException(
                    "CouchDB document ID must be assigned before saving."
            );
        }

        // Remove empty revision values.
        // CouchDB generates the revision for new documents.
        if (document.getRev() != null && document.getRev().isBlank()) {
            document.setRev(null);
        }

        Map<String, Object> response = client.put()
                .uri("/{database}/{id}", database, document.getId())
                .body(document)
                .retrieve()
                .body(Map.class);

        if (response != null && response.get("rev") != null) {
            document.setRev(response.get("rev").toString());
        }

        return document;
    }

    // Retrieve a document using its ID
    public <T extends CouchDocument> T findById(
            String database,
            String id,
            Class<T> type) {

        return client.get()
                .uri("/{database}/{id}", database, id)
                .retrieve()
                .body(type);
    }

    // Retrieve all documents from a database
    public List<Map<String, Object>> findAll(String database) {

        Map<String, Object> response = client.get()
                .uri("/{database}/_all_docs?include_docs=true", database)
                .retrieve()
                .body(Map.class);

        if (response == null ||
                !(response.get("rows") instanceof List<?> rows)) {
            return List.of();
        }

        return rows.stream()
                .filter(Map.class::isInstance)
                .map(Map.class::cast)
                .map(row -> (Map<String, Object>) row.get("doc"))
                .filter(java.util.Objects::nonNull)
                .filter(doc -> !String.valueOf(doc.get("_id")).startsWith("_design/"))
                .toList();
    }
}
