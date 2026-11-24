package com.barclays.trade.repository;

import com.barclays.trade.model.Trade;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;
import org.springframework.web.client.RestClientResponseException;

@Repository
public class TradeRepository {
    private static final String DATABASE = "trades";
    private final CouchDbRepository couchDb;
    private final ObjectMapper objectMapper;

    public TradeRepository(CouchDbRepository couchDb, ObjectMapper objectMapper) {
        this.couchDb = couchDb;
        this.objectMapper = objectMapper;
    }

    public Trade save(Trade document) {
        return couchDb.save(DATABASE, document, Trade.class);
    }

    public Trade findById(String id) {
        try {
            return couchDb.findById(DATABASE, id, Trade.class);
        } catch (RestClientResponseException exception) {
            if (exception.getStatusCode().value() == 404) return null;
            throw exception;
        }
    }

    public List<Map<String, Object>> findAll() {
        return couchDb.findAll(DATABASE);
    }

    public Page findPage(String startKey, int limit) {
        List<Map<String, Object>> documents = couchDb.findPage(DATABASE, startKey, limit);
        List<Trade> trades = documents.stream().map(document -> objectMapper.convertValue(document, Trade.class)).toList();
        String lastId = documents.isEmpty() ? null : String.valueOf(documents.getLast().get("_id"));
        return new Page(trades, lastId, documents.size() < limit);
    }

    public List<Trade> findByIds(List<String> ids) {
        return couchDb.findByIds(DATABASE, ids).stream()
                .map(document -> objectMapper.convertValue(document, Trade.class)).toList();
    }

    public List<CouchDbRepository.BulkResult> saveBatch(List<Trade> documents) {
        return couchDb.saveBatch(DATABASE, documents);
    }

    public Changes findOutboxChanges(String since, int limit) {
        CouchDbRepository.Changes changes = couchDb.findChanges(DATABASE, since, limit);
        return new Changes(changes.documents().stream()
                .map(document -> objectMapper.convertValue(document, Trade.class)).toList(),
                changes.lastSequence(), changes.exhausted());
    }

    public record Changes(List<Trade> trades, String lastSequence, boolean exhausted) {}

    public record Page(List<Trade> trades, String lastId, boolean exhausted) {}
}
