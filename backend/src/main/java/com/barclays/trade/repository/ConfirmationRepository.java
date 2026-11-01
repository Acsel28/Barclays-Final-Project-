package com.barclays.trade.repository;

import com.barclays.trade.model.Confirmation;
import org.springframework.stereotype.Repository;
import java.util.List;
import java.util.Map;

@Repository
public class ConfirmationRepository {
    private static final String DATABASE = "confirmations";
    private final CouchDbRepository couchDb;

    public ConfirmationRepository(CouchDbRepository couchDb) {
        this.couchDb = couchDb;
    }

    public Confirmation save(Confirmation document) {
        return couchDb.save(DATABASE, document, Confirmation.class);
    }

    public Confirmation findById(String id) {
        return couchDb.findById(DATABASE, id, Confirmation.class);
    }

    public List<Map<String, Object>> findAll() {
        return couchDb.findAll(DATABASE);
    }
}
