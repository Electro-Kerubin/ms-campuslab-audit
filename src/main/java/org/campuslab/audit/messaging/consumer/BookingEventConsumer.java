package org.campuslab.audit.messaging.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.campuslab.audit.dto.AuditTimelineEntry;
import org.campuslab.audit.dto.BookingEventEnvelope;
import org.campuslab.audit.exception.InvalidAuditEventException;
import org.campuslab.audit.messaging.producer.AuditTimelineProducer;
import org.campuslab.audit.service.AuditEventService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consume los eventos de reserva que publica ms-campuslab-bookings, los registra como hechos auditables y publica
 * el resumen actualizado del timeline de la reserva en audit.timeline.
 *
 * Es solo la capa de mensajería: interpreta el mensaje y delega. La lógica (validar, guardar sin duplicados, calcular el
 * resumen) vive en {@link AuditEventService}.
 *
 * Consumer group "audit-group" (spring.kafka.consumer.group-id): las instancias de este servicio comparten el grupo y
 * se reparten las particiones de bookings.events; report-group lee el mismo tópico de forma independiente.
 *
 * Política de errores (ver KafkaConsumerConfig):
 * - mensaje ilegible o incompleto (InvalidAuditEventException): no se reintenta, va directo a la DLT
 * - cualquier otra falla (p. ej. la base de datos no responde, Kafka no confirma el timeline): se reintenta con
 *   backoff y luego va a la DLT
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class BookingEventConsumer {

    /** Valor de audit_events.source_topic para los eventos que llegan por este consumidor. */
    public static final String SOURCE = "bookings.events";

    private final ObjectMapper objectMapper;
    private final AuditEventService auditEventService;
    private final AuditTimelineProducer timelineProducer;

    @KafkaListener(topics = "${campuslab.audit.topic}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(ConsumerRecord<String, String> record) {
        BookingEventEnvelope envelope;
        try {
            envelope = objectMapper.readValue(record.value(), BookingEventEnvelope.class);
        } catch (JsonProcessingException | IllegalArgumentException exception) {
            throw new InvalidAuditEventException(
                    "JSON ilegible en " + record.topic() + "-" + record.partition() + "@" + record.offset(), exception);
        }

        boolean recorded = auditEventService.record(envelope, SOURCE);
        if (!recorded) {
            log.debug("Evento {} repetido: no se vuelve a guardar, pero se republica el timeline (es idempotente)", envelope.eventId());
        }

        // Se publica incluso si el evento ya estaba guardado: si la vez anterior falló DESPUÉS de guardar (p. ej. Kafka
        // sin confirmar), este reintento es el que completa el trabajo. El resumen se recalcula desde la base.
        AuditTimelineEntry timeline = auditEventService.timelineSummary(envelope.payload().bookingId());
        timelineProducer.publish(timeline, envelope.traceId(), envelope.correlationId());
    }
}
