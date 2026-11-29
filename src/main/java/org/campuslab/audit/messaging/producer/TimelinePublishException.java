package org.campuslab.audit.messaging.producer;

/**
 * No se pudo publicar el timeline de una reserva en audit.timeline (clúster sin respuesta, réplicas insuficientes...).
 * Es una falla TRANSITORIA: el consumidor de bookings.events la reintenta con backoff antes de mandar el mensaje a la DLT.
 */
public class TimelinePublishException extends RuntimeException {

    public TimelinePublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
