package com.barclays.trade.service;
import java.time.Instant;
import java.util.Map;
/** Tolerant readers for partial historical CouchDB records. */
final class AnalyticsData {
    private AnalyticsData() {}
    @SuppressWarnings("unchecked")
    static Map<String, Object> object(Object value) {
        return value instanceof Map<?, ?> ? (Map<String, Object>) value : Map.of();
    }
    static String text(Map<String, Object> doc, String key) {
        Object value = doc.get(key); return value == null ? "" : value.toString();
    }
    static Double number(Object value) {
        if (!(value instanceof Number n) || !Double.isFinite(n.doubleValue())) return null;
        return n.doubleValue();
    }
    static Instant instant(Object value) {
        try { return value == null ? null : Instant.parse(value.toString()); }
        catch (RuntimeException invalid) { return null; }
    }
    static boolean unresolved(Map<String, Object> exception) {
        return !java.util.Set.of("RESOLVED", "CLOSED").contains(text(exception, "status"));
    }
}
