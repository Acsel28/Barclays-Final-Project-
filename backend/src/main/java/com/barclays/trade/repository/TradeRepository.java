package com.barclays.trade.repository;

import com.barclays.trade.model.Trade;
import org.springframework.stereotype.Repository;
import java.util.List;
import java.util.Map;

@Repository
public class TradeRepository {
    private static final String DATABASE = "trades";
    private final CouchDbRepository couchDb;

    public TradeRepository(CouchDbRepository couchDb) {
        this.couchDb = couchDb;
    }

    public Trade save(Trade document) {
        return couchDb.save(DATABASE, document, Trade.class);
    }

    public Trade findById(String id) {
        return couchDb.findById(DATABASE, id, Trade.class);
    }

    public List<Map<String, Object>> findAll() {
        return couchDb.findAll(DATABASE);
    }
}
