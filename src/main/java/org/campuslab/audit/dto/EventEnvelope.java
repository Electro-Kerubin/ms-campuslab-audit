package org.campuslab.audit.dto;

import java.time.Instant;
import java.util.UUID;

/**
 * Envelope común de los mensajes que PUBLICA este servicio (CONTEXT.md): type, eventId, timestamp, traceId,
 * correlationId + payload. El de los mensajes que recibe de bookings es {@link BookingEventEnvelope}.
 */
public record EventEnvelope<T>(
        String type,
        String eventId,
        Instant timestamp,
        String traceId,
        String correlationId,
        T payload
) {

    /** Hereda traceId y correlationId del mensaje que originó este (la trazabilidad atraviesa los tópicos). */
    public static <T> EventEnvelope<T> of(String type, T payload, String traceId, String correlationId) {
        String id = UUID.randomUUID().toString();
        return new EventEnvelope<>(type, id, Instant.now(), traceId == null ? id : traceId,
                correlationId == null ? id : correlationId, payload);
    }
}
