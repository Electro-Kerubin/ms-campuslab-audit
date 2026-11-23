# 🧪 CampusLab

Plataforma unificada para la reserva de laboratorios y equipos académicos en una red de 20 laboratorios de instituciones de educación superior.

## 📋 Contexto

Actualmente los laboratorios se reservan por correo y el stock de insumos se lleva en planillas, generando choques de horario, equipos no devueltos y nula visibilidad de ocupación. CampusLab centraliza:

- Reserva de laboratorios y equipos vía web
- Administración de stock de insumos
- Notificación a estudiantes (email/push) y técnicos (ticket de preparación)
- Panel de operaciones en tiempo real (reservas por hora, tiempo de ciclo, equipos ocupados)
- Auditoría de eventos académicos (quién solicitó, aprobó, entregó o recibió de vuelta un equipo)

## 🏗️ Arquitectura

Sistema de **microservicios** con frontend Angular, backend Spring Boot, autenticación federada vía Azure AD, mensajería asíncrona con RabbitMQ y streaming de eventos con Kafka.

```
                    ┌─────────────┐
                    │   Angular   │
                    │  (MSAL)     │
                    └──────┬──────┘
                           │ JWT (Bearer)
                           ▼
                  ┌────────────────┐
                  │ AWS API Gateway│
                  │ (JWT Authorizer)│
                  └────────┬───────┘
                           ▼
                  ┌────────────────┐
                  │ ms-campuslab-bff│
                  │ (Spring Security)│
                  └────────┬───────┘
                           ▼
        ┌──────────────────┼──────────────────┐
        ▼                  ▼                  ▼
┌───────────────┐  ┌───────────────┐  ┌───────────────┐
│ ms-bookings    │  │ ms-catalog     │  │ ms-notify      │
│ (PostgreSQL)   │  │ (PostgreSQL)   │  │ (sin DB)       │
└───────┬───────┘  └───────────────┘  └───────┬───────┘
        │ eventos                              │ consume
        ▼                                       ▼
┌───────────────┐                      ┌───────────────┐
│ Kafka          │                      │ RabbitMQ       │
│ (bookings.events)│                    │ (colas cmd.*)  │
└───────┬───────┘                      └───────────────┘
        ▼
┌───────────────┐  ┌───────────────┐
│ ms-audit       │  │ ms-report      │
│ (PostgreSQL)   │  │ (PostgreSQL)   │
└───────────────┘  └───────────────┘
```

### Flujo de seguridad

```
JWT (Azure AD) → API Gateway → ms-campuslab-bff → microservicio de dominio
```

- **App Registration** "CampusLab" en Azure AD: `clientId`, `redirectUri`, `authority = https://login.microsoftonline.com/<TENANT_ID>/`
- **MSAL Angular**: protege rutas y adjunta `Bearer <access_token>` a cada request
- **AWS API Gateway** (HTTP API) con JWT Authorizer: `issuer = https://login.microsoftonline.com/<TENANT_ID>/v2.0`, `audience = api://<API_CLIENT_ID>`
- **Spring Security** en cada servicio: valida el JWT vía `security.oauth2.resourceserver.jwt.issuer-uri` y autoriza según rol

### Roles

| Rol | Responsabilidad |
|---|---|
| Admin | Administra el catálogo de labs/equipos y ve KPIs de ocupación |
| Técnico (Operador) | Aprueba reservas, prepara la sala y registra devoluciones |
| Estudiante (Cliente) | Solicita y sigue sus reservas |
| Auditor | Consulta el timeline. Solo lectura |

## 📦 Repositorios del proyecto

| Repositorio | Descripción |
|---|---|
| `frontend-campuslab` | Angular + MSAL |
| `ms-campuslab-bff` | Backend For Frontend (Spring Boot + Spring Security) |
| `ms-campuslab-bookings` | Microservicio de reservas (Spring Boot + PostgreSQL) |
| `ms-campuslab-catalog` | Microservicio de catálogo de labs/equipos/insumos (Spring Boot + PostgreSQL) |
| `ms-campuslab-notify` | Consumidor RabbitMQ para notificaciones (Spring Boot) |
| `ms-campuslab-report` | Consumidor Kafka para reportería/KPIs (Spring Boot + PostgreSQL) |
| `ms-campuslab-audit` | Consumidor Kafka para auditoría/timeline (Spring Boot + PostgreSQL) |
| `infra` | `apps/compose.yml` · `mq/compose.yml` · `kafka/compose.yml` |
| `docs` | Documentación del proyecto |

> Se optó por **multi-repo** (un repositorio por microservicio) en línea con la arquitectura de microservicios del caso, permitiendo pipelines y despliegues independientes por servicio.

## 🗄️ Base de Datos

Se utiliza **PostgreSQL** como motor relacional para los microservicios `bookings`, `catalog`, `audit` y `report`. `notify` no requiere base de datos (solo consume mensajes).

## 🚀 Quick Start (por repositorio de backend)

### Requisitos Previos
- Java 21 (JDK Temurin)
- Maven 3.8+
- Docker & Docker Compose
- PostgreSQL 16+
- Acceso a RabbitMQ y Kafka (levantados desde `infra/`)

### Instalación

```bash
git clone <url-del-repositorio>
cd <nombre-microservicio>

mvn clean compile
mvn test
mvn package
```

### Ejecutar Localmente

```bash
# Con Maven
mvn spring-boot:run

# Con Docker
docker build -t <nombre-microservicio>:latest .
docker run -p <puerto>:<puerto> <nombre-microservicio>:latest
```

---

## 📋 Estrategia de Ramificación: GitFlow

Cada repositorio del proyecto (BFF, cada microservicio, frontend) sigue la misma estrategia GitFlow.

### ¿Por qué GitFlow?

- **Control y estabilidad**: `main` contiene siempre código estable y desplegable; `develop` integra los avances antes de llegar a producción.
- **Trabajo en equipo sin bloqueos**: con múltiples microservicios y 2 integrantes, cada quien puede avanzar en `feature/*` de su servicio sin interferir con el resto.
- **Corrección de errores urgente**: `hotfix/*` permite reparar bugs críticos en producción sin interrumpir el desarrollo en curso en `develop`.
- **Releases controlados**: al ser un sistema usado por 20 laboratorios en producción, GitFlow permite preparar y validar versiones mediante `release/*` antes de liberarlas.
- **Trazabilidad para auditoría**: dado que el propio sistema audita eventos académicos, es coherente mantener también un historial de cambios de código claro y trazable.

### Estructura de Ramas

```
main (producción)
└─ release/x.y.z
    └─ hotfix/<nombre-descriptivo>

develop (integración)
└─ feature/<nombre-descriptivo>
└─ bugfix/<nombre-descriptivo>
```

| Rama | Propósito |
|---|---|
| `main` | Código en producción, siempre estable |
| `develop` | Integración de features antes de pasar a producción |
| `feature/<nombre>` | Desarrollo de nuevas funcionalidades |
| `bugfix/<nombre>` | Corrección de errores detectados en desarrollo |
| `release/<version>` | Preparación y estabilización de una nueva versión |
| `hotfix/<nombre>` | Corrección urgente directamente sobre producción |

### Workflow Típico

**Crear nueva funcionalidad:**
```bash
git checkout develop
git pull origin develop
git checkout -b feature/nombre-descriptivo
# ... cambios ...
git commit -m "feat: descripcion del cambio"
git push -u origin feature/nombre-descriptivo
# Pull Request -> develop
```

**Hotfix de emergencia:**
```bash
git checkout main
git pull origin main
git checkout -b hotfix/nombre-descriptivo
# ... corrección ...
git commit -m "fix: descripcion de la correccion"
git push -u origin hotfix/nombre-descriptivo
# Pull Request -> main Y develop
```

---

## 📐 Guía de Buenas Prácticas

### Naming de ramas
- `feature/<nombre-descriptivo>` — ej: `feature/booking-status-transition`
- `bugfix/<nombre-descriptivo>`
- `hotfix/<nombre-descriptivo>` — ej: `hotfix/fix-jwt-audience-validation`
- `release/<version>` — ej: `release/1.0.0`

### Convención de mensajes de commit (Conventional Commits)

| Prefijo | Uso |
|---|---|
| `feat:` | Nueva funcionalidad |
| `fix:` | Corrección de bug |
| `docs:` | Cambios en documentación |
| `refactor:` | Refactorización sin cambio de comportamiento |
| `test:` | Agregar o modificar tests |
| `chore:` | Tareas de mantenimiento (configs, dependencias) |

Ejemplo: `feat: agregar endpoint de creacion de reserva`

### Estructura de carpetas (por microservicio)

```
src/
├── main/
│   ├── java/org/campuslab/<dominio>/
│   │   ├── controller/
│   │   ├── service/
│   │   ├── repository/
│   │   ├── entity/
│   │   ├── dto/
│   │   ├── messaging/       # productores/consumidores RabbitMQ o Kafka
│   │   └── security/
│   └── resources/
│       └── application.yml
└── test/
    └── java/org/campuslab/<dominio>/
```

### Control de versiones (Semantic Versioning)

- **MAJOR** (1.x.x → 2.0.0): cambios incompatibles en la API
- **MINOR** (1.0.x → 1.1.0): nueva funcionalidad compatible
- **PATCH** (1.0.0 → 1.0.1): corrección de bugs

## 🔑 Pull Requests y Revisión de Código

- Todo cambio hacia `develop` o `main` pasa por **Pull Request**, nunca push directo.
- Cada PR describe: qué cambia, por qué y cómo probarlo.
- El pipeline CI/CD (build + tests) debe pasar en verde antes de mergear.

## 👥 Equipo

- *(completar con integrantes del equipo)*

---

**Última actualización:** *(actualizar en cada cambio relevante)*
# ms-campuslab-audit

---

## 🧾 Cómo funciona este servicio

Registra **quién hizo qué sobre una reserva, cuándo y desde dónde** y lo expone en modo solo lectura.

```
ms-campuslab-bookings ──(evento)──▶ Kafka  bookings.events ──▶ ms-campuslab-audit ──▶ PostgreSQL (audit_db)
                                         │                                     └──(resumen por reserva)──▶ Kafka audit.timeline ──▶ ms-campuslab-report
                                         └─ si el mensaje es inválido o falla ──▶ bookings.events.DLT
Frontend ─▶ BFF GET /api/audit ─▶ ms-campuslab-audit GET /api/audit/events   (solo ADMIN y AUDITOR)
```

- **Consumidor** (`messaging/consumer`): lee `bookings.events`, lo convierte en un hecho auditable y lo guarda de forma
  **idempotente** (`event_id` único: un mensaje repetido no se guarda dos veces).
- **Productor** (`messaging/producer`): después de registrar el hecho, publica en `audit.timeline` el **resumen del timeline de esa reserva**
  (estado actual, primer y último hecho, cantidad de hechos), con clave = `bookingId`. El tópico es `compact,delete`: Kafka conserva solo el
  último resumen de cada reserva, así `ms-campuslab-report` obtiene el estado actual de cada una (y calcula el tiempo de ciclo) sin consultar
  esta base. El envío espera la confirmación de las réplicas (`acks=all`): si falla, el mensaje de `bookings.events` se reintenta (el registro es
  idempotente y el resumen se recalcula desde la base, así un reintento nunca duplica ni publica un resumen viejo).
- **Errores**: un mensaje ilegible o incompleto va **directo** a `bookings.events.DLT` (reintentarlo no lo arregla); una falla
  transitoria (p. ej. la base de datos) se reintenta con backoff exponencial y luego va a la DLT. Nunca bloquea los mensajes siguientes.
- **Quién y desde dónde**: `ms-campuslab-bookings` agrega al evento el correo, nombre y rol del JWT y la IP del cliente
  (`X-Forwarded-For`, que el BFF reenvía desde API Management).

### Configuración de Kafka

Todo el cliente está en `application.yml` (`spring.kafka`) y los tópicos en `campuslab.kafka.topics` + `config/KafkaTopicConfig`:

| Qué | Valor | Por qué |
|---|---|---|
| Consumer group | `audit-group` | Las instancias del servicio se reparten las particiones de `bookings.events`; `report-group` lee el mismo tópico por su cuenta |
| `enable-auto-commit` / `ack-mode` | `false` / `record` | El offset se confirma después de procesar (o de mandar a la DLT) cada mensaje |
| `partition.assignment.strategy` | `CooperativeStickyAssignor` | Al sumar/quitar instancias solo se mueven las particiones necesarias |
| `concurrency` | `3` | Un hilo por partición |
| Productor | `acks=all`, idempotente, `snappy`, `linger.ms=20`, `batch.size=32 KB` | Un resumen confirmado no se pierde ni se duplica; menos viajes de red |
| `audit.timeline` | 3 particiones · 3 réplicas · `compact,delete` · 30 días | Tópico de estado: último resumen por reserva |
| `bookings.events.DLT` | 3 particiones · 3 réplicas · `delete` · 14 días | Mensajes que no se pudieron procesar |

Con un Kafka de un solo broker: `KAFKA_TOPIC_REPLICAS=1`. Detalle de la topología: `campuslab-infra/kafka/README.md`.

### API (solo lectura, roles ADMIN y AUDITOR)

| Verbo | Ruta | Qué devuelve |
|---|---|---|
| `GET` | `/api/audit/events?type=&actor=&bookingId=&from=&to=&limit=` | Hechos del más reciente al más antiguo (límite 200 por defecto, máx. 1000) |
| `GET` | `/api/audit/bookings/{bookingId}/events` | Timeline de una reserva, del más antiguo al más reciente |

`type` es el código del evento (`BOOKING_CREATED`, `BOOKING_APPROVED`, `BOOKING_PREP_STARTED`, `BOOKING_IN_USE`, `BOOKING_RETURNED`,
`BOOKING_CANCELLED`); `actor` busca texto en el correo o el nombre; `from` (inclusivo) y `to` (exclusivo) son instantes ISO-8601.

### Ejecutar en local

```bash
docker compose up -d                                   # PostgreSQL audit-db en el puerto 5436
# Kafka: campuslab-infra/kafka  ->  docker compose -f compose.dev.yml up -d
TENANT_ID=<tenant de Azure AD> mvn spring-boot:run     # puerto 8086
```

| Variable | Por defecto | Uso |
|---|---|---|
| `DB_HOST` / `DB_PORT` / `DB_NAME` / `DB_USER` / `DB_PASSWORD` | `localhost` / `5436` / `audit_db` / `audit` / `audit` | Base de datos |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka (varios brokers separados por coma) |
| `KAFKA_TOPIC_REPLICAS` / `KAFKA_TOPIC_MIN_ISR` | `3` / `2` | Réplicas de los tópicos que declara este servicio (1 con un solo broker) |
| `TENANT_ID` | `changeme` | Tenant de Azure AD que emite el JWT |
| `SERVER_PORT` | `8086` | Puerto HTTP |

### Tests

`mvn test`. Las pruebas unitarias y de capa web no necesitan nada. `AuditKafkaFlowTest` prueba la **mensajería** contra un broker Kafka real
**embebido** (sin Docker) y con el `application.yml` real: consumir → registrar → publicar en `audit.timeline`, y qué pasa al fallar
(reintentos con backoff y DLT con la causa en los headers). `AuditBrokerFlowTest` prueba el flujo completo contra Kafka y PostgreSQL reales
(tópico y grupo únicos por ejecución) y se omite solo si no están en `localhost:9092` / `localhost:5436`.
