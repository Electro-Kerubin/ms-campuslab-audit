package org.campuslab.audit.dto;

import java.time.Instant;

/**
 * Estado del timeline de UNA reserva, tal como viaja por el tópico audit.timeline (dentro de un {@link EventEnvelope}).
 *
 * El tópico usa la clave bookingId y política de limpieza "compact,delete": Kafka conserva solo el último mensaje de
 * cada reserva, o sea su historial resumido más reciente. Quien lo lee (ms-campuslab-report) obtiene en un solo mensaje
 * cuándo empezó la reserva, en qué estado está y cuántos hechos lleva, sin consultar la base de auditoría.
 *
 * Es un resumen, no el historial completo: el detalle de cada hecho se consulta por /api/audit.
 */
public record AuditTimelineEntry(
        Long bookingId,
        Long resourceId,
        /** Tipo del último hecho registrado (BOOKING_APPROVED...). */
        String lastEventType,
        /** Estado de la reserva tras el último hecho (SOLICITADA, APROBADA, ..., DEVUELTA, CANCELADA). */
        String lastStatus,
        /** Cuándo ocurrió el primer hecho de la reserva (la solicitud). */
        Instant firstEventAt,
        /** Cuándo ocurrió el último hecho. */
        Instant lastEventAt,
        /** Cantidad de hechos registrados de la reserva. */
        int eventCount,
        String lastActorEmail,
        String lastActorRole
) {

    /** Tipo de mensaje del envelope. */
    public static final String TYPE = "AUDIT_TIMELINE_UPDATED";
}
