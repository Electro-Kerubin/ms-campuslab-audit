package org.campuslab.audit.config;

import java.util.Map;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * Tópicos Kafka que este servicio posee y cómo se administran (prefijo campuslab.kafka.topics en application.yml).
 * Es la única fuente de estos nombres y parámetros.
 *
 * Topología del proyecto (CONTEXT.md §9). Este servicio es dueño de audit.timeline y de la DLT de lo que consume:
 * <pre>
 *  tópico               particiones  réplicas  cleanup         retención  por qué
 *  audit.timeline       3            3         compact,delete  30 días    último estado de cada reserva (clave bookingId)
 *  bookings.events.DLT  3            3         delete          14 días    eventos que este servicio no pudo procesar
 * </pre>
 * (bookings.events lo declara ms-campuslab-bookings, su productor.)
 */
@Validated
@ConfigurationProperties(prefix = "campuslab.kafka.topics")
public record KafkaTopicsProperties(
        /** Copias de cada partición. 3 en el clúster del proyecto; 1 en el Kafka de desarrollo de un solo broker. */
        @Min(1) @DefaultValue("3") short replicas,
        /** Réplicas que deben confirmar una escritura con acks=all. Nunca supera a "replicas". */
        @Min(1) @DefaultValue("2") short minInsyncReplicas,
        @Valid @NotNull TopicSpec auditTimeline,
        @Valid @NotNull TopicSpec bookingsEventsDlt
) {

    /** Un tópico: nombre, paralelismo máximo (particiones), cuánto se conserva y configuraciones adicionales. */
    public record TopicSpec(
            @NotBlank String name,
            @Min(1) int partitions,
            @NotBlank @Pattern(regexp = "delete|compact|compact,delete", message = "cleanupPolicy: delete, compact o compact,delete")
            String cleanupPolicy,
            @NotNull @Min(-1) Long retentionMs,
            /** Otras configuraciones del tópico (p. ej. las de compactación). */
            @DefaultValue Map<String, String> extra
    ) {
    }

    /** min.insync.replicas efectivo: con 1 réplica no puede exigirse 2 (ningún productor con acks=all podría escribir). */
    public short effectiveMinInsyncReplicas() {
        return (short) Math.min(minInsyncReplicas, replicas);
    }
}
