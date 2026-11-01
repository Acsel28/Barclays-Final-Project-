package com.barclays.trade.repository;

import com.barclays.trade.model.TradeException;
import org.springframework.stereotype.Repository;
import java.util.List;
import java.util.Map;

@Repository
public class ExceptionRepository {
    private static final String DATABASE = "exceptions";
    private final CouchDbRepository couchDb;

    public ExceptionRepository(CouchDbRepository couchDb) {
        this.couchDb = couchDb;
    }

    public TradeException save(TradeException document) {
        return couchDb.save(DATABASE, document, TradeException.class);
    }

    public TradeException findById(String id) {
        return couchDb.findById(DATABASE, id, TradeException.class);
    }

    public List<Map<String, Object>> findAll() {
        return couchDb.findAll(DATABASE);
    }
}
