package org.campuslab.audit.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.campuslab.audit.config.KafkaTopicsProperties.TopicSpec;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declara los tópicos de los que este servicio es dueño, con sus particiones, réplicas y configuración. Spring Boot
 * (KafkaAdmin) los crea al arrancar si no existen; si ya existen no los toca (no pisa lo que haya ajustado el
 * administrador de Kafka) y, si hay menos particiones que las declaradas, agrega las que faltan.
 *
 * Los parámetros de administración, y por qué:
 *  audit.timeline
 *   - cleanup.policy=compact,delete: Kafka conserva solo el ÚLTIMO mensaje de cada clave (bookingId) = el resumen más
 *     reciente de cada reserva, y además borra lo que supere la retención. Es un tópico de "estado", no de eventos.
 *   - retention.ms = 30 días: una reserva sin actividad por más de un mes sale del tópico.
 *   - segment.ms = 1 día, min.cleanable.dirty.ratio = 0.1, delete.retention.ms = 1 día: la compactación solo actúa sobre
 *     segmentos cerrados; con segmentos diarios y un umbral bajo se compacta pronto sin consumir disco de más.
 *  bookings.events.DLT
 *   - cleanup.policy=delete, retention 14 días: los mensajes fallidos se conservan dos semanas para analizar la causa
 *     (los headers kafka_dlt-* la traen) y reprocesarlos una vez corregido el problema.
 *  Ambos: 3 particiones (paralelismo de los consumidores), 3 réplicas y min.insync.replicas=2 (con acks=all, una
 *  escritura confirmada no se pierde aunque caiga un broker).
 *
 * El clúster de campuslab-infra desactiva la creación automática de tópicos: sin esta declaración (o sin el administrador
 * de Kafka / los scripts de infra) los tópicos no existirían.
 */
@Configuration
@EnableConfigurationProperties(KafkaTopicsProperties.class)
public class KafkaTopicConfig {

    @Bean
    public NewTopic auditTimelineTopic(KafkaTopicsProperties topics) {
        return build(topics.auditTimeline(), topics);
    }

    @Bean
    public NewTopic bookingsEventsDltTopic(KafkaTopicsProperties topics) {
        return build(topics.bookingsEventsDlt(), topics);
    }

    private static NewTopic build(TopicSpec spec, KafkaTopicsProperties topics) {
        TopicBuilder builder = TopicBuilder.name(spec.name())
                .partitions(spec.partitions())
                .replicas(topics.replicas())
                .config("cleanup.policy", spec.cleanupPolicy())
                .config("retention.ms", String.valueOf(spec.retentionMs()))
                .config("min.insync.replicas", String.valueOf(topics.effectiveMinInsyncReplicas()));
        spec.extra().forEach(builder::config);
        return builder.build();
    }
}
