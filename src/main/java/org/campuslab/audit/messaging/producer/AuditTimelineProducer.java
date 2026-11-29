package org.campuslab.audit.messaging.producer;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.campuslab.audit.config.KafkaTopicsProperties;
import org.campuslab.audit.dto.AuditTimelineEntry;
import org.campuslab.audit.dto.EventEnvelope;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Publica el resumen del timeline de una reserva en el tópico audit.timeline (nombre en campuslab.kafka.topics).
 *
 * - Clave = bookingId: todos los resúmenes de una reserva caen en la misma partición (orden garantizado) y la
 *   compactación del tópico conserva solo el último.
 * - El envío es SÍNCRONO (espera la confirmación de las réplicas, acks=all): si no se confirma, lanza una excepción y
 *   el consumidor de bookings.events reintenta ese mensaje con backoff y, si se agotan los reintentos, lo manda a la DLT.
 *   Así no se pierde un resumen. Como el registro del hecho es idempotente y el resumen se recalcula desde la base, un
 *   reintento nunca duplica nada: publicar dos veces el mismo resumen es inocuo (el tópico se compacta).
 * - El valor se serializa a JSON aquí (el KafkaTemplate de este servicio usa StringSerializer, igual que la DLT, que
 *   republica el texto original del mensaje fallido).
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class AuditTimelineProducer {

    public static final String HEADER_EVENT_TYPE = "eventType";
    public static final String HEADER_EVENT_ID = "eventId";
    public static final String HEADER_TRACE_ID = "traceId";
    public static final String HEADER_CORRELATION_ID = "correlationId";

    /** Espera máxima por la confirmación del clúster (delivery.timeout.ms del productor es 30 s). */
    private static final long CONFIRMATION_TIMEOUT_SECONDS = 35;

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final KafkaTopicsProperties topics;

    /**
     * @param traceId       trazabilidad del mensaje de bookings que originó este resumen (se conserva de punta a punta)
     * @param correlationId idem
     * @throws TimelinePublishException si el clúster no confirma la escritura
     */
    public void publish(AuditTimelineEntry entry, String traceId, String correlationId) {
        EventEnvelope<AuditTimelineEntry> envelope = EventEnvelope.of(AuditTimelineEntry.TYPE, entry, traceId, correlationId);
        String topic = topics.auditTimeline().name();

        String json;
        try {
            json = objectMapper.writeValueAsString(envelope);
        } catch (JsonProcessingException e) {
            throw new TimelinePublishException("No se pudo serializar el timeline de la reserva " + entry.bookingId(), e);
        }

        ProducerRecord<String, String> record = new ProducerRecord<>(topic, null, String.valueOf(entry.bookingId()), json);
        addHeader(record, HEADER_EVENT_TYPE, envelope.type());
        addHeader(record, HEADER_EVENT_ID, envelope.eventId());
        addHeader(record, HEADER_TRACE_ID, envelope.traceId());
        addHeader(record, HEADER_CORRELATION_ID, envelope.correlationId());

        try {
            kafkaTemplate.send(record).get(CONFIRMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            log.info("Timeline publicado en {}: bookingId={}, estado={}, hechos={}",
                    topic, entry.bookingId(), entry.lastStatus(), entry.eventCount());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TimelinePublishException("Se interrumpió el envío del timeline de la reserva " + entry.bookingId(), e);
        } catch (ExecutionException | TimeoutException e) {
            throw new TimelinePublishException("Kafka no confirmó el timeline de la reserva " + entry.bookingId()
                    + " en " + topic + ": " + e.getMessage(), e);
        }
    }

    private static void addHeader(ProducerRecord<String, String> record, String name, String value) {
        if (value != null) {
            record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
        }
    }
}
