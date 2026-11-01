package com.barclays.trade.repository;

import com.barclays.trade.model.AuditEvent;
import org.springframework.stereotype.Repository;
import java.util.List;
import java.util.Map;

@Repository
public class AuditRepository {
    private static final String DATABASE = "audit";
    private final CouchDbRepository couchDb;

    public AuditRepository(CouchDbRepository couchDb) {
        this.couchDb = couchDb;
    }

    public AuditEvent save(AuditEvent document) {
        return couchDb.save(DATABASE, document, AuditEvent.class);
    }

    public AuditEvent findById(String id) {
        return couchDb.findById(DATABASE, id, AuditEvent.class);
    }

    public List<Map<String, Object>> findAll() {
        return couchDb.findAll(DATABASE);
    }
}
