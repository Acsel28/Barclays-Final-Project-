package com.barclays.trade.repository;

import com.barclays.trade.model.IdempotencyRecord;
import org.springframework.stereotype.Repository;
import org.springframework.web.client.RestClientResponseException;

@Repository
public class CouchDbIdempotencyRepository implements IdempotencyRepository {
    private static final String DATABASE = "idempotency";
    private final CouchDbRepository couchDb;

    public CouchDbIdempotencyRepository(CouchDbRepository couchDb) {
        this.couchDb = couchDb;
    }

    /** Returns null only for CouchDB 404; other database failures remain visible to the caller. */
    @Override
    public IdempotencyRecord findById(String id) {
        try {
            return couchDb.findById(DATABASE, id, IdempotencyRecord.class);
        } catch (RestClientResponseException exception) {
            if (exception.getStatusCode().value() == 404) return null;
            throw exception;
        }
    }

    /** CouchDB _rev is retained on the record and provides the compare-and-swap condition. */
    @Override
    public IdempotencyRecord save(IdempotencyRecord record) {
        return couchDb.save(DATABASE, record, IdempotencyRecord.class);
    }
}
