package org.campuslab.audit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.campuslab.audit.config.KafkaConsumerConfig;
import org.campuslab.audit.config.KafkaTopicConfig;
import org.campuslab.audit.dto.AuditTimelineEntry;
import org.campuslab.audit.messaging.consumer.BookingEventConsumer;
import org.campuslab.audit.messaging.producer.AuditTimelineProducer;
import org.campuslab.audit.service.AuditEventService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

/**
 * El flujo de mensajería de audit contra un broker Kafka REAL (embebido en la JVM del test, sin Docker) y con el
 * application.yml REAL: consumir bookings.events -> registrar -> publicar el resumen en audit.timeline, y qué pasa
 * cuando algo falla (reintentos con backoff y DLT). La base de datos va simulada: aquí se prueba la mensajería.
 *
 * Cada test usa tópicos y grupo propios (sufijo único), así no se cruzan entre sí.
 */
@SpringJUnitConfig
@EmbeddedKafka(partitions = 3, count = 1)
class AuditKafkaFlowTest {

    @Configuration
    static class Empty {
    }

    @Autowired
    private EmbeddedKafkaBroker broker;

    private final ObjectMapper json = new ObjectMapper();
    private AuditEventService service;
    private String suffix;
    private String eventsTopic;
    private String timelineTopic;

    @BeforeEach
    void setUp() {
        service = mock(AuditEventService.class);
        suffix = UUID.randomUUID().toString().substring(0, 8);
        eventsTopic = "bookings.events.it-" + suffix;
        timelineTopic = "audit.timeline.it-" + suffix;
        when(service.record(any(), eq("bookings.events"))).thenReturn(true);
        when(service.timelineSummary(any())).thenAnswer(call -> new AuditTimelineEntry(
                call.getArgument(0), 3L, "BOOKING_APPROVED", "APROBADA",
                Instant.parse("2026-10-19T10:00:00Z"), Instant.parse("2026-10-19T11:00:00Z"), 2, "tec@duocuc.cl", "TECNICO"));
    }

    // El contexto usa el application.yml de verdad (ConfigDataApplicationContextInitializer); solo se cambia lo que
    // identifica al entorno de prueba: broker, tópicos, grupo y los tiempos de reintento
    private ApplicationContextRunner runner(String... extra) {
        List<String> properties = new ArrayList<>(List.of(
                "spring.kafka.bootstrap-servers=" + broker.getBrokersAsString(),
                "spring.kafka.consumer.group-id=audit-it-" + suffix,
                "campuslab.audit.topic=" + eventsTopic,
                "campuslab.kafka.topics.audit-timeline.name=" + timelineTopic,
                "campuslab.kafka.topics.replicas=1",                       // el broker de prueba tiene 1 nodo
                "campuslab.audit.retry.max-attempts=3",
                "campuslab.audit.retry.initial-interval-ms=100"));
        properties.addAll(List.of(extra));
        return new ApplicationContextRunner()
                .withInitializer(new ConfigDataApplicationContextInitializer())
                .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class, JacksonAutoConfiguration.class))
                .withUserConfiguration(KafkaConsumerConfig.class, KafkaTopicConfig.class, BookingEventConsumer.class,
                        AuditTimelineProducer.class)
                .withBean(AuditEventService.class, () -> service)
                .withPropertyValues(properties.toArray(String[]::new));
    }

    // ---------- Configuración ----------

    @Test
    void laConfiguracionDelClienteDelApplicationYmlEstaActiva() {
        runner().run(context -> {
            @SuppressWarnings("unchecked")
            ConsumerFactory<String, String> consumers = context.getBean(ConsumerFactory.class);
            Map<String, Object> config = consumers.getConfigurationProperties();
            assertThat(config.get("group.id")).isEqualTo("audit-it-" + suffix);
            assertThat(config.get("auto.offset.reset")).isEqualTo("earliest");
            assertThat(String.valueOf(config.get("enable.auto.commit"))).isEqualTo("false");
            assertThat(String.valueOf(config.get("max.poll.records"))).isEqualTo("100");
            assertThat(config.get("partition.assignment.strategy").toString()).contains("CooperativeStickyAssignor");
            assertThat(String.valueOf(config.get("session.timeout.ms"))).isEqualTo("30000");
            assertThat(String.valueOf(config.get("heartbeat.interval.ms"))).isEqualTo("10000");

            var producers = context.getBean(org.springframework.kafka.core.ProducerFactory.class).getConfigurationProperties();
            assertThat(producers.get("acks")).isEqualTo("all");
            assertThat(String.valueOf(producers.get("enable.idempotence"))).isEqualTo("true");
            assertThat(producers.get("compression.type")).isEqualTo("snappy");

            // 3 hilos consumidores por instancia, uno por partición de bookings.events
            MessageListenerContainer container = context.getBean(KafkaListenerEndpointRegistry.class).getListenerContainers()
                    .iterator().next();
            assertThat(container).isInstanceOf(org.springframework.kafka.listener.ConcurrentMessageListenerContainer.class);
            assertThat(((org.springframework.kafka.listener.ConcurrentMessageListenerContainer<?, ?>) container).getConcurrency()).isEqualTo(3);
        });
    }

    @Test
    void losTopicosSeDeclaranConSusParticionesRetencionYPoliticaDeLimpieza() {
        runner().run(context -> {
            try (AdminClient admin = AdminClient.create(Map.<String, Object>of("bootstrap.servers", broker.getBrokersAsString()))) {
                await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                        assertThat(admin.describeTopics(List.of(timelineTopic)).allTopicNames().get().get(timelineTopic).partitions()).hasSize(3));

                var timeline = new ConfigResource(ConfigResource.Type.TOPIC, timelineTopic);
                var dlt = new ConfigResource(ConfigResource.Type.TOPIC, "bookings.events.DLT");
                await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                        assertThat(admin.describeTopics(List.of("bookings.events.DLT")).allTopicNames().get()).isNotEmpty());
                var configs = admin.describeConfigs(List.of(timeline, dlt)).all().get();

                var timelineConfig = configs.get(timeline);
                assertThat(timelineConfig.get("cleanup.policy").value()).isEqualTo("compact,delete");   // tópico de estado
                assertThat(timelineConfig.get("retention.ms").value()).isEqualTo("2592000000");          // 30 días
                assertThat(timelineConfig.get("min.cleanable.dirty.ratio").value()).isEqualTo("0.1");
                assertThat(timelineConfig.get("segment.ms").value()).isEqualTo("86400000");
                assertThat(timelineConfig.get("min.insync.replicas").value()).isEqualTo("1");            // ajustado a 1 réplica

                var dltConfig = configs.get(dlt);
                assertThat(dltConfig.get("cleanup.policy").value()).isEqualTo("delete");
                assertThat(dltConfig.get("retention.ms").value()).isEqualTo("1209600000");               // 14 días
            }
        });
    }

    // ---------- Flujo feliz ----------

    @Test
    void unEventoDeBookingsSeRegistraYPublicaElTimelineConClaveBookingIdYLaTrazabilidadOriginal() {
        runner().run(context -> {
            send(eventsTopic, "7", event("ev-1", 7L, "APROBADA", "trace-abc"));

            ConsumerRecord<String, String> published = firstRecord(timelineTopic);

            verify(service, atLeast(1)).record(any(), eq("bookings.events"));
            assertThat(published.key()).isEqualTo("7");                                  // clave = bookingId: orden y compactación
            JsonNode envelope = json.readTree(published.value());
            assertThat(envelope.get("type").asText()).isEqualTo("AUDIT_TIMELINE_UPDATED");
            assertThat(envelope.get("eventId").asText()).isNotBlank();
            assertThat(envelope.get("traceId").asText()).isEqualTo("trace-abc");         // la trazabilidad atraviesa los tópicos
            JsonNode payload = envelope.get("payload");
            assertThat(payload.get("bookingId").asLong()).isEqualTo(7L);
            assertThat(payload.get("resourceId").asLong()).isEqualTo(3L);
            assertThat(payload.get("lastEventType").asText()).isEqualTo("BOOKING_APPROVED");
            assertThat(payload.get("lastStatus").asText()).isEqualTo("APROBADA");
            assertThat(payload.get("eventCount").asInt()).isEqualTo(2);
            assertThat(Instant.parse(payload.get("firstEventAt").asText())).isEqualTo(Instant.parse("2026-10-19T10:00:00Z"));
            assertThat(header(published, "traceId")).isEqualTo("trace-abc");
            assertThat(header(published, "eventType")).isEqualTo("AUDIT_TIMELINE_UPDATED");
        });
    }

    @Test
    void unEventoRepetidoTambienRepublicaElTimeline() {
        when(service.record(any(), eq("bookings.events"))).thenReturn(false);
        runner().run(context -> {
            send(eventsTopic, "8", event("ev-dup", 8L, "APROBADA", "trace-dup"));

            assertThat(firstRecord(timelineTopic).key()).isEqualTo("8");
        });
    }

    // ---------- Errores ----------

    @Test
    void unMensajeIlegibleVaDirectoALaDltSinReintentosYElConsumidorSigueConElSiguiente() {
        runner().run(context -> {
            send(eventsTopic, "9", "{esto no es json");
            send(eventsTopic, "9", event("ev-ok", 9L, "SOLICITADA", "trace-ok"));

            // el evento válido de DESPUÉS se procesa: el malo no bloquea la partición
            assertThat(firstRecord(timelineTopic).key()).isEqualTo("9");

            ConsumerRecord<String, String> dead = firstRecord(eventsTopic + ".DLT");
            assertThat(dead.value()).isEqualTo("{esto no es json");                      // el mensaje original, intacto
            assertThat(header(dead, "kafka_dlt-original-topic")).isEqualTo(eventsTopic);
            assertThat(header(dead, "kafka_dlt-exception-message")).contains("JSON ilegible");
            verify(service, times(1)).record(any(), any());                              // solo el válido llegó al servicio
        });
    }

    @Test
    void unaFallaTransitoriaSeReintentaConBackoffYAlFinalSeProcesa() {
        when(service.record(any(), eq("bookings.events")))
                .thenThrow(new IllegalStateException("base de datos caída"))
                .thenThrow(new IllegalStateException("base de datos caída"))
                .thenReturn(true);
        runner().run(context -> {
            send(eventsTopic, "10", event("ev-retry", 10L, "APROBADA", "trace-retry"));

            assertThat(firstRecord(timelineTopic).key()).isEqualTo("10");

            verify(service, times(3)).record(any(), any());                              // 2 fallos + 1 éxito
            assertThat(recordsIn(eventsTopic + ".DLT", Duration.ofSeconds(2))).isEmpty(); // nunca llegó a la DLT
        });
    }

    @Test
    void unaFallaPermanenteAgotaLosReintentosYVaALaDltConLaCausaEnLosHeaders() {
        when(service.record(any(), eq("bookings.events"))).thenThrow(new IllegalStateException("base de datos caída"));
        runner().run(context -> {
            String message = event("ev-dead", 11L, "APROBADA", "trace-dead");
            send(eventsTopic, "11", message);

            ConsumerRecord<String, String> dead = firstRecord(eventsTopic + ".DLT");

            assertThat(dead.value()).isEqualTo(message);
            assertThat(header(dead, "kafka_dlt-exception-message")).contains("base de datos caída");
            assertThat(header(dead, "kafka_dlt-original-topic")).isEqualTo(eventsTopic);
            verify(service, times(3)).record(any(), any());                              // max-attempts = 3
            assertThat(recordsIn(timelineTopic, Duration.ofSeconds(2))).isEmpty();       // un mensaje fallido no publica timeline
        });
    }

    // ---------- helpers ----------

    private static String event(String eventId, long bookingId, String status, String traceId) {
        return "{\"type\":\"BOOKING_" + status + "\",\"eventId\":\"" + eventId + "\",\"timestamp\":1792384344.653502000,"
                + "\"traceId\":\"" + traceId + "\",\"correlationId\":\"" + traceId + "\",\"payload\":{"
                + "\"bookingId\":" + bookingId + ",\"resourceId\":3,\"studentEmail\":\"alumno@duocuc.cl\",\"status\":\"" + status + "\","
                + "\"startTime\":\"2026-10-20T10:00\",\"endTime\":\"2026-10-20T12:00\",\"actorEmail\":\"tec@duocuc.cl\","
                + "\"actorName\":\"Rodrigo Muñoz\",\"actorRole\":\"TECNICO\",\"clientIp\":\"200.1.2.3\"}}";
    }

    private void send(String topic, String key, String value) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", broker.getBrokersAsString());
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        try (var producer = new org.apache.kafka.clients.producer.KafkaProducer<String, String>(props)) {
            producer.send(new org.apache.kafka.clients.producer.ProducerRecord<>(topic, key, value)).get();
        }
    }

    private ConsumerRecord<String, String> firstRecord(String topic) {
        List<ConsumerRecord<String, String>> found = recordsIn(topic, Duration.ofSeconds(40), 1);
        assertThat(found).as("mensajes en %s", topic).isNotEmpty();
        return found.get(0);
    }

    private List<ConsumerRecord<String, String>> recordsIn(String topic, Duration wait) {
        return recordsIn(topic, wait, Integer.MAX_VALUE);
    }

    private List<ConsumerRecord<String, String>> recordsIn(String topic, Duration wait, int stopAt) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "reader-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        List<ConsumerRecord<String, String>> found = new ArrayList<>();
        long deadline = System.nanoTime() + wait.toNanos();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            while (System.nanoTime() < deadline && found.size() < stopAt) {
                consumer.poll(Duration.ofMillis(300)).forEach(found::add);
            }
        }
        return found;
    }

    private static String header(ConsumerRecord<?, ?> record, String name) {
        var header = record.headers().lastHeader(name);
        assertThat(header).as("header %s", name).isNotNull();
        return new String(header.value(), StandardCharsets.UTF_8);
    }
}
