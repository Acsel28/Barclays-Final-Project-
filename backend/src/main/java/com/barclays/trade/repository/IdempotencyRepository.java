package com.barclays.trade.repository;

import com.barclays.trade.model.IdempotencyRecord;

/** Persistence boundary; production implementation uses CouchDB revision CAS. */
public interface IdempotencyRepository {
    IdempotencyRecord findById(String id);
    IdempotencyRecord save(IdempotencyRecord record);
}
