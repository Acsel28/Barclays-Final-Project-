package com.capstone.events.model;

import com.capstone.events.EventType;
import java.time.Instant;

public record MessageHeader(
        String messageId,
        String correlationId,
        EventType eventType,
        String schemaVersion,
        Instant createdTimestamp
) {}
