
package com.barclays.trade.repository;

import com.barclays.trade.model.CouchDocument;
import org.springframework.stereotype.Repository;
import org.springframework.web.client.RestClient;

import java.util.List;
import java.util.Map;
import java.util.ArrayList;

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

    /** Bounded _all_docs page; the caller keeps the last id as a restart-safe scan cursor. */
    public List<Map<String, Object>> findPage(String database, String startKey, int limit) {
        if (limit < 1) throw new IllegalArgumentException("Page limit must be positive.");
        Map<String, Object> response = client.get()
                .uri(uriBuilder -> {
                    var builder = uriBuilder.path("/{database}/_all_docs")
                            .queryParam("include_docs", "true")
                            .queryParam("limit", limit);
                    if (startKey != null) builder.queryParam("startkey", jsonString(startKey)).queryParam("skip", 1);
                    return builder.build(database);
                })
                .retrieve()
                .body(Map.class);
        if (response == null || !(response.get("rows") instanceof List<?> rows)) return List.of();
        List<Map<String, Object>> documents = new ArrayList<>();
        for (Object entry : rows) {
            if (!(entry instanceof Map<?, ?> row) || !(row.get("doc") instanceof Map<?, ?> doc)) continue;
            Object id = doc.get("_id");
            if (id != null && !String.valueOf(id).startsWith("_design/")) {
                documents.add((Map<String, Object>) doc);
            }
        }
        return List.copyOf(documents);
    }

    /** Normal durable CouchDB bulk writes, with independent revision-CAS results per document. */
    public List<BulkResult> saveBatch(String database, List<? extends CouchDocument> documents) {
        if (documents.isEmpty()) return List.of();
        var ids = documents.stream().map(CouchDocument::getId).collect(java.util.stream.Collectors.toSet());
        if (ids.contains(null) || ids.size() != documents.size()) throw new IllegalArgumentException("Unique document IDs are required.");
        List<?> response = client.post().uri("/{database}/_bulk_docs", database)
                .body(Map.of("docs", documents)).retrieve().body(List.class);
        if (response == null || response.size() != documents.size()) throw new IllegalStateException("Incomplete CouchDB bulk acknowledgement.");
        List<BulkResult> results = new ArrayList<>();
        var remaining = new java.util.HashSet<>(ids);
        for (Object entry : response) {
            if (!(entry instanceof Map<?, ?> row) || !(row.get("id") instanceof String id) || !remaining.remove(id)) {
                throw new IllegalStateException("Invalid CouchDB bulk acknowledgement.");
            }
            String error = row.get("error") == null ? null : row.get("error").toString();
            if (error == null && (!Boolean.TRUE.equals(row.get("ok")) || row.get("rev") == null)) {
                throw new IllegalStateException("Unconfirmed CouchDB bulk write.");
            }
            results.add(new BulkResult(id, row.get("rev") == null ? null : row.get("rev").toString(), error));
        }
        return List.copyOf(results);
    }

    public record BulkResult(String id, String revision, String error) {
        public BulkResult(String id, String error) { this(id, null, error); }
    }

    /** One consistent reference snapshot; missing IDs are absent, database/transport failures propagate. */
    public List<Map<String, Object>> findByIds(String database, List<String> ids) {
        if (ids.isEmpty()) return List.of();
        Map<String, Object> response = client.post().uri("/{database}/_all_docs?include_docs=true", database)
                .body(Map.of("keys", ids)).retrieve().body(Map.class);
        if (response == null || !(response.get("rows") instanceof List<?> rows)) {
            throw new IllegalStateException("Invalid CouchDB keyed lookup response.");
        }
        List<Map<String, Object>> documents = new ArrayList<>();
        for (Object entry : rows) {
            if (!(entry instanceof Map<?, ?> row)) throw new IllegalStateException("Invalid keyed lookup row.");
            if ("not_found".equals(row.get("error"))) continue;
            if (row.get("value") instanceof Map<?, ?> value && Boolean.TRUE.equals(value.get("deleted"))) continue;
            if (row.get("error") != null) throw new IllegalStateException("CouchDB keyed lookup failed.");
            if (!(row.get("doc") instanceof Map<?, ?> doc)) throw new IllegalStateException("Missing keyed lookup document.");
            if (!Boolean.TRUE.equals(doc.get("_deleted"))) documents.add((Map<String, Object>) doc);
        }
        return List.copyOf(documents);
    }

    /** Incremental, bounded outbox discovery; an opaque sequence is acknowledged only after publication. */
    public Changes findChanges(String database, String since, int limit) {
        if (limit < 1) throw new IllegalArgumentException("Change limit must be positive.");
        Map<String, Object> response = client.get()
                .uri("/{database}/_changes?include_docs=true&since={since}&limit={limit}", database, since, limit)
                .retrieve().body(Map.class);
        if (response == null || response.get("last_seq") == null
                || !(response.get("results") instanceof List<?> rows)
                || !(response.get("pending") instanceof Number pending)) {
            throw new IllegalStateException("Invalid CouchDB changes response; retaining outbox checkpoint.");
        }
        List<Map<String, Object>> documents = new ArrayList<>();
        for (Object entry : rows) {
            if (!(entry instanceof Map<?, ?> row)) throw new IllegalStateException("Invalid CouchDB change row.");
            if (Boolean.TRUE.equals(row.get("deleted"))) continue;
            if (!(row.get("doc") instanceof Map<?, ?> doc)) throw new IllegalStateException("Missing changed document.");
            if (!String.valueOf(doc.get("_id")).startsWith("_design/")) documents.add((Map<String, Object>) doc);
        }
        return new Changes(List.copyOf(documents), response.get("last_seq").toString(), pending.longValue() == 0);
    }

    public record Changes(List<Map<String, Object>> documents, String lastSequence, boolean exhausted) {}

    private static String jsonString(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }
}
