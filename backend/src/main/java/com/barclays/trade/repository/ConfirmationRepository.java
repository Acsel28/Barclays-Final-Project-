package com.barclays.trade.repository;

import com.barclays.trade.model.Confirmation;
import org.springframework.stereotype.Repository;
import org.springframework.web.client.RestClientResponseException;
import tools.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;

@Repository
public class ConfirmationRepository {
    private static final String DATABASE = "confirmations";
    private final CouchDbRepository couchDb;
    private final ObjectMapper objectMapper;

    public ConfirmationRepository(CouchDbRepository couchDb, ObjectMapper objectMapper) {
        this.couchDb = couchDb;
        this.objectMapper = objectMapper;
    }

    public Confirmation save(Confirmation document) {
        return couchDb.save(DATABASE, document, Confirmation.class);
    }

    public Confirmation findById(String id) {
        return couchDb.findById(DATABASE, id, Confirmation.class);
    }

    public Confirmation findOptionalById(String id) {
        try { return couchDb.findById(DATABASE, id, Confirmation.class); }
        catch (RestClientResponseException exception) {
            if (exception.getStatusCode().value() == 404) return null;
            throw exception;
        }
    }

    public List<Map<String, Object>> findAll() {
        return couchDb.findAll(DATABASE);
    }

    /** Supersedes older generated Kafka confirmations only after the newer one is durable. */
    public void supersedeOlderKafkaConfirmations(String tradeId, int confirmedVersion, java.util.function.BooleanSupplier claimCurrent) {
        if (confirmedVersion <= 1) return;
        for (int attempt = 0; attempt < 8; attempt++) {
            boolean conflict = false;
            for (Map<String, Object> row : couchDb.findAll(DATABASE)) {
                if (!tradeId.equals(row.get("tradeId"))) continue;
                Confirmation older = objectMapper.convertValue(row, Confirmation.class);
                if (older.getTradeVersion() == null || older.getTradeVersion() >= confirmedVersion
                        || !"GENERATED".equals(older.getStatus())) continue;
                if (!claimCurrent.getAsBoolean()) throw new com.barclays.trade.service.TransientIngestionException(
                        "Confirmation lease is stale.", com.capstone.events.Stages.CONFIRMATION);
                older.setStatus("SUPERSEDED");
                try { save(older); }
                catch (RestClientResponseException failure) {
                    if (failure.getStatusCode().value() != 409) throw failure;
                    conflict = true;
                    break;
                }
            }
            if (!conflict) return;
        }
        throw new IllegalStateException("Could not supersede prior confirmations after repeated CouchDB conflicts.");
    }
}
