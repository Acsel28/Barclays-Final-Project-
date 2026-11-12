package com.capstone.replay.audit;

import java.util.List;

/**
 * Persistence interface for replay audit events.
 * MVP: InMemoryReplayAuditRepository.
 * M5 will provide a CouchDB-backed @Primary impl — no code change in ReplayService.
 */
public interface ReplayAuditRepository {

    void save(ReplayAuditEvent event);

    List<ReplayAuditEvent> findRecent(int limit);

    List<ReplayAuditEvent> findByMessageId(String messageId);
}
