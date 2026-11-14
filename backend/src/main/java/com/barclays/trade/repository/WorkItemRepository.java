package com.barclays.trade.repository;

import com.barclays.trade.model.WorkItem;
import org.springframework.stereotype.Repository;
import java.util.List;
import java.util.Map;
import org.springframework.web.client.RestClientResponseException;

@Repository
public class WorkItemRepository {
    private static final String DATABASE = "workitems";
    private final CouchDbRepository couchDb;

    public WorkItemRepository(CouchDbRepository couchDb) {
        this.couchDb = couchDb;
    }

    public WorkItem save(WorkItem document) {
        return couchDb.save(DATABASE, document, WorkItem.class);
    }

    public WorkItem findById(String id) {
        return couchDb.findById(DATABASE, id, WorkItem.class);
    }

    public WorkItem findOptionalById(String id) {
        try { return findById(id); }
        catch (RestClientResponseException exception) {
            if (exception.getStatusCode().value() == 404) return null;
            throw exception;
        }
    }

    public List<Map<String, Object>> findAll() {
        return couchDb.findAll(DATABASE);
    }
}
