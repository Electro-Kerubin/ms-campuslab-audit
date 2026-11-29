package org.campuslab.audit.config;

import java.nio.charset.StandardCharsets;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.campuslab.audit.exception.InvalidAuditEventException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

/**
 * Qué pasa cuando el consumidor no puede procesar un mensaje (CONTEXT.md: "*.DLT por consumidor").
 *
 * <pre>
 *  Situación                                           Decisión                                 Destino
 *  --------------------------------------------------  ---------------------------------------  ------------------
 *  Mensaje ilegible o incompleto (InvalidAuditEvent)   sin reintentos                           bookings.events.DLT
 *  Falla transitoria (base de datos, red, Kafka)       reintentos con backoff exponencial;      bookings.events.DLT
 *                                                      si se agotan, se manda a la DLT
 *  Procesado correctamente / evento repetido           se confirma (offset avanza)              -
 * </pre>
 *
 * Un mensaje en la DLT no se pierde: queda para inspeccionarlo y reprocesarlo (los headers kafka_dlt-* dicen por qué
 * falló y de dónde vino); el consumidor sigue con el siguiente. Spring Boot toma estos beans (CommonErrorHandler y
 * RecordInterceptor) y los aplica solo a todos los @KafkaListener.
 */
@Configuration
public class KafkaConsumerConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerConfig.class);

    /** Clave del MDC (contexto del log) con el traceId del evento: aparece en todas las líneas de log de su procesamiento. */
    public static final String MDC_TRACE_ID = "traceId";
    public static final String MDC_BOOKING_ID = "bookingId";

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(
            KafkaOperations<?, ?> kafkaOperations,
            @Value("${campuslab.audit.retry.max-attempts:5}") int maxAttempts,
            @Value("${campuslab.audit.retry.initial-interval-ms:1000}") long initialIntervalMs,
            @Value("${campuslab.audit.retry.multiplier:2.0}") double multiplier) {

        // La DLT se llama <tópico>.DLT; partición -1 = que Kafka elija, así no depende del número de particiones
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaOperations,
                (record, exception) -> new TopicPartition(record.topic() + ".DLT", -1));

        // maxAttempts cuenta el primer intento; el back-off cuenta solo los reintentos
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(Math.max(0, maxAttempts - 1));
        backOff.setInitialInterval(initialIntervalMs);
        backOff.setMultiplier(multiplier);

        DefaultErrorHandler handler = new DefaultErrorHandler((record, exception) -> {
            log.error("Mensaje enviado a la DLT: {}-{}@{} ({})",
                    record.topic(), record.partition(), record.offset(), exception.getMessage());
            recoverer.accept(record, exception);
        }, backOff);
        // Reintentar un mensaje que nunca va a ser válido solo retrasa su llegada a la DLT
        handler.addNotRetryableExceptions(InvalidAuditEventException.class);
        // Cada intento fallido queda en el log con su contexto (WARN) antes del ERROR final de la DLT
        handler.setRetryListeners(new RetryListener() {
            @Override
            public void failedDelivery(ConsumerRecord<?, ?> record, Exception ex, int deliveryAttempt) {
                log.warn("Fallo al procesar {}-{}@{} (intento {} de {}), se reintentará: {}",
                        record.topic(), record.partition(), record.offset(), deliveryAttempt, maxAttempts, ex.getMessage());
            }
        });
        return handler;
    }

    /**
     * Pone en el MDC el traceId (header de Kafka) y la clave (bookingId) mientras se procesa cada mensaje, y los quita
     * al terminar: así todo log del flujo (incluido el de los servicios) sale con el traceId del evento que lo originó.
     */
    @Bean
    public RecordInterceptor<Object, Object> traceContextInterceptor() {
        return new RecordInterceptor<>() {
            @Override
            public ConsumerRecord<Object, Object> intercept(ConsumerRecord<Object, Object> record, Consumer<Object, Object> consumer) {
                Header trace = record.headers().lastHeader(MDC_TRACE_ID);
                if (trace != null && trace.value() != null) {
                    MDC.put(MDC_TRACE_ID, new String(trace.value(), StandardCharsets.UTF_8));
                }
                if (record.key() != null) {
                    MDC.put(MDC_BOOKING_ID, String.valueOf(record.key()));
                }
                return record;
            }

            @Override
            public void afterRecord(ConsumerRecord<Object, Object> record, Consumer<Object, Object> consumer) {
                MDC.remove(MDC_TRACE_ID);
                MDC.remove(MDC_BOOKING_ID);
            }
        };
    }
}
