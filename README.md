# Flight Booking Microservices Platform (Saga Orchestration)

[![Microservices CI/CD Pipeline](https://github.com/rashidsrana/flight-booking-saga-microservices/actions/workflows/ci.yml/badge.svg)](https://github.com/<your-username>/saga-orchestration/actions/workflows/ci.yml)

An event-driven flight reservation system built with **Java 25**, **Spring Boot 4.2.0**, **Spring Cloud** (Eureka, Config Server, API Gateway), **Apache Kafka 4.x (KRaft Mode)**, **MySQL 8**, **Redis** distributed caching, and **Prometheus + Grafana** observability—with automated **GitHub Actions CI/CD** and **Docker Compose** orchestration.

---

## Table of Contents
1. [Architecture Overview](#architecture-overview)
2. [Project Modules (8 Modules)](#project-modules-8-modules)
3. [Kafka Saga Orchestration Flows](#kafka-saga-orchestration-flows)
4. [Distributed Caching with Redis](#distributed-caching-with-redis)
5. [Observability & Auto-Provisioned Grafana Dashboards](#observability--auto-provisioned-grafana-dashboards)
6. [GitHub Actions CI/CD Pipeline](#github-actions-cicd-pipeline)
7. [Prerequisites & Building All Modules](#prerequisites--building-all-modules)
8. [Running the Full Stack with Docker Compose](#running-the-full-stack-with-docker-compose)
9. [Database Setup & Sample Seed Data](#database-setup--sample-seed-data)
10. [End-to-End API Testing Guide (4 Saga Scenarios)](#end-to-end-api-testing-guide-4-saga-scenarios)
11. [Running Unit Tests](#running-unit-tests)

---

## Architecture Overview

```text
                        ┌──────────────────────┐
                        │   Client / Postman   │
                        └──────────┬───────────┘
                                   │ HTTP + JWT Bearer Token
                                   ▼
                        ┌──────────────────────┐
                        │     API Gateway      │  (:8080)
                        │  (JWT Auth & Routes) │
                        └──────────┬───────────┘
                                   │ Service Discovery (lb://)
          ┌────────────────────────┼────────────────────────┐
          │                        │                        │
          ▼                        ▼                        ▼
┌───────────────────┐    ┌──────────────────┐    ┌─────────────────────┐
│Booking Orchestrator│   │ Booking Service  │    │Seat Inventory Svc   │
│      (:8181)      │    │     (:9191)      │    │       (:9292)       │
└─────────┬─────────┘    └────────┬─────────┘    └──────────┬──────────┘
          │                       │                         │
          │         ┌─────────────┴─────────────┐           │
          │         ▼                           ▼           │
          │  ┌─────────────┐             ┌─────────────┐    │
          │  │    MySQL    │             │    Redis    │◄───┘
          │  │   (:3307)   │             │   (:6379)   │
          │  └─────────────┘             └─────────────┘
          │
          ▼
┌──────────────────────────────────────────────────────────┐
│                 Apache Kafka Broker (:9092)              │
│  Topics: booking-events | seat-events | payment-events   │
└─────────┬───────────────────────┬────────────────────────┘
          │                       │
          ▼                       ▼
┌──────────────────┐    ┌──────────────────┐
│ Payment Service  │    │  Eureka & Config │
│     (:9393)      │    │ (:8761 / :8888)  │
└────────┬─────────┘    └──────────────────┘
         │
         ▼
┌──────────────────────────────────────────────────────────┐
│        Prometheus (:9090) ──────► Grafana (:3000)        │
└──────────────────────────────────────────────────────────┘
```

### Core Architectural Highlights
* **Asynchronous Saga Orchestration:** `booking-orchestrator` coordinates distributed transactions across `booking-service`, `seat-inventory-service`, and `payment-service` via Kafka topics—eliminating blocking `RestTemplate` chains and enabling idempotent payment processing with multi-step compensating rollbacks.
* **Abandoned Hold Auto-Expiration:** A `@Scheduled` background worker in `seat-inventory-service` automatically releases `LOCKED` seats older than **10 minutes** back to `AVAILABLE` and notifies the orchestrator to fail abandoned `PENDING` bookings.
* **Read-Through Caching & Event-Driven Eviction:** High-traffic seat maps (`flightSeats`) and booking lookups (`bookings`) are cached in Redis with automatic `@CacheEvict` invalidation on every state transition.
* **Centralized Configuration & Service Discovery:** Spring Cloud Config Server serves environment-specific profiles (`default` for local IDE execution, `docker` for containerized networking) while Netflix Eureka handles dynamic routing.

---

## Project Modules (8 Modules)

| Module | Port | Role & Key Responsibilities | Database Tables Owned |
| :--- | :--- | :--- | :--- |
| **`discovery-server`** | `8761` | Netflix Eureka service registry for dynamic microservice discovery. | None |
| **`config-server`** | `8888` | Spring Cloud Config Server centralizing YAML properties across `default` and `docker` profiles. | None |
| **`api-gateway`** | `8080` | Spring Cloud Gateway single entry point with JWT authentication filter and Eureka load-balanced routing. | None |
| **`booking-orchestrator`** | `8181` | Central Saga coordinator exposing REST/Swagger endpoints to initiate bookings, cancellations, seat changes, and reschedules. | None (Stateless) |
| **`booking-service`** | `9191` | Persists reservations (`PENDING`, `CONFIRMED`, `FAILED`, `CANCELLED`), caches lookups in Redis, and exports custom Saga metrics. | `Booking`, `Booking_seatIds` |
| **`seat-inventory-service`** | `9292` | Manages flight seat availability (`AVAILABLE`, `LOCKED`, `RESERVED`), 10-minute `@Scheduled` lock expiration, and Redis seat caching. | `seat_inventory` |
| **`payment-service`** | `9393` | Processes ticket charges (`COMPLETED`, `FAILED`) idempotently (threshold: `2000`) and executes reimbursements (`REFUNDED`). | `payments` |
| **`booking-commons`** | N/A | Shared library containing DTOs, Kafka event records, topic constants, and enums (`BookingStatus`, `PaymentStatus`, `CabinClass`, `SeatStatus`). | None |

---

## Kafka Saga Orchestration Flows

### 1. Forward Flow (Happy Path)
1. **Create Booking (`PENDING`):** Client sends `POST /orchestrator/bookings` $\rightarrow$ `booking-orchestrator` generates a `bookingId` and publishes `BookingCreatedEvent(status="PENDING")` and `SeatReservedEvent(reserved=true)`.
2. **Lock Seats (`LOCKED`):** `seat-inventory-service` verifies all requested seats are `AVAILABLE`, marks them `LOCKED`, evicts `flightSeats::{flightId}` in Redis, and publishes confirmation.
3. **Process Payment (`COMPLETED`):** `booking-orchestrator` triggers `payment-service`. When `amount <= 2000`, `payment-service` saves `COMPLETED` and publishes `BookingPaymentEvent(paymentCompleted=true)`.
4. **Finalize (`CONFIRMED` & `RESERVED`):** `booking-orchestrator` sends confirmation commands:
   * `booking-service` updates booking status `PENDING` $\rightarrow$ `CONFIRMED` and increments `bookings.confirmed`.
   * `seat-inventory-service` promotes seats `LOCKED` $\rightarrow$ `RESERVED`.

### 2. Compensation Flow (Failure, Timeout, or Cancellation)
* **Payment Declined (`amount > 2000`) or 10-Minute Timeout:**
  `Seat Service Release (AVAILABLE)` $\rightarrow$ `Booking Service (FAILED)`
* **Confirmed Booking Cancellation:**
  `Payment Refund (REFUNDED)` $\rightarrow$ `Seat Service Release (AVAILABLE)` $\rightarrow$ `Booking Service (CANCELLED)`
* **Seat Change & Flight Reschedule:**
  Locks newly requested seats first without releasing original seats until fare-difference payment (if any) completes.

---

## Distributed Caching with Redis

Redis (`redis:7-alpine` on port `6379`) uses a custom `RedisCacheManager` configured with Jackson `JavaTimeModule` and default typing to serialize `LocalDateTime` fields safely.

| Service | Cache Name | Key | Eviction Strategy |
| :--- | :--- | :--- | :--- |
| **`seat-inventory-service`** | `flightSeats` | `#flightId` | `@CacheEvict` on seat lock, confirmation, rollback, seat change, reschedule, and `@Scheduled` expiration. |
| **`booking-service`** | `bookings` | `#bookingCode` | `@CacheEvict` on `processBooking`, `updateBookingSeats`, and `rescheduleBooking`. |

Inspect live cache keys in Redis:
```powershell
docker exec -it redis-cache redis-cli KEYS "*"
docker exec -it redis-cache redis-cli GET "flightSeats::FLIGHT_101"
```

---

## Observability & Auto-Provisioned Grafana Dashboards

All microservices expose `/actuator/prometheus` via Spring Boot Actuator and Micrometer.

### Custom Business Metrics
* **`bookings_total` / `bookings_created_total`** (`booking-service`): Incremented when a new `PENDING` booking is created (tagged by `flight`).
* **`bookings_confirmed_total`** (`booking-service`): Incremented when a booking reaches `CONFIRMED`.
* **`bookings_failed_total`** (`booking-service`): Incremented when a booking transitions to `FAILED`.
* **`bookings_cancelled_total`** (`booking-service`): Incremented when a confirmed booking is cancelled/refunded.
* **`seats_expired_total`** (`seat-inventory-service`): Incremented by the count of abandoned `LOCKED` seats auto-released after 10 minutes.

### Monitoring Folder Structure & Auto-Provisioning
Grafana automatically provisions both the Prometheus data source and the **Flight Booking Saga & Microservices Observability** dashboard on startup via volume mounts in `docker-compose.yml`:

```text
monitoring/
├── prometheus.yml                                  # Scrapes /actuator/prometheus across all 5 services
└── grafana/
    ├── dashboards/
    │   └── flight-booking-saga-dashboard.json      # Pre-built Saga + JVM + HTTP dashboard
    └── provisioning/
        ├── dashboards/
        │   └── dashboard.yml                       # Auto-loads JSON dashboards from /var/lib/grafana/dashboards
        └── datasources/
            └── prometheus.yml                      # Auto-configures http://prometheus:9090 as default data source
```

* **Prometheus UI:** `http://localhost:9090` (check **Status → Targets** to verify all 5 services are `UP`).
* **Grafana UI:** `http://localhost:3000` (default credentials: `admin` / `admin` — navigate to **Dashboards → Flight Booking Saga & Microservices Observability**; optionally import community dashboard **`19004`** for additional Spring Boot 3.x JVM metrics).

---

## GitHub Actions CI/CD Pipeline

The repository includes an automated CI/CD workflow at `.github/workflows/ci.yml` that runs on every push and pull request to `main`, `master`, or `develop`:

1. **`build-and-test` (JDK 25 / Temurin):**
   * Installs `booking-commons` into the runner's local Maven repository (`mvn clean install -DskipTests`).
   * Runs `mvn clean verify` across all 7 Spring Boot microservices to execute JUnit 5 + Mockito + Micrometer `SimpleMeterRegistry` unit tests.
   * Uploads packaged JAR artifacts for downstream container verification.
2. **`docker-build-verify`:**
   * Validates `docker-compose.yml` syntax (`docker compose config -q`).
   * Builds all 7 microservice Docker images to guarantee container build integrity before merge.

---

## Prerequisites & Building All Modules

* **Java JDK 25** (or IntelliJ IDEA bundled JDK 25)
* **Apache Maven 3.9+**
* **Docker Desktop** (with Docker Compose v2)

Build `booking-commons` first so all microservices resolve the shared DTOs and events, then package the 7 runnable services:

```powershell
mvn clean install -DskipTests -f booking-commons/pom.xml
mvn clean package -DskipTests -f discovery-server/pom.xml
mvn clean package -DskipTests -f config-server/pom.xml
mvn clean package -DskipTests -f api-gateway/pom.xml
mvn clean package -DskipTests -f booking-orchestrator/pom.xml
mvn clean package -DskipTests -f booking-service/pom.xml
mvn clean package -DskipTests -f seat-inventory-service/pom.xml
mvn clean package -DskipTests -f payment-service/pom.xml
```

---

## Running the Full Stack with Docker Compose

Ensure no local Windows Kafka or IDE processes are occupying ports `8080`, `8181`, `8761`, `8888`, `9092`, `9191`, `9292`, or `9393`, then run:

```powershell
# Build images and start all infrastructure + microservices + monitoring
docker compose up --build -d

# Check container status
docker compose ps
```

### Infrastructure & Service Endpoints
* **Complete Service URL & Credential Sheet:** See [`service-links.txt`](./service-links.txt) for all local and Docker endpoints.
* **Eureka Dashboard:** `http://localhost:8761`
* **API Gateway:** `http://localhost:8080`
* **Booking Orchestrator (Swagger UI):** `http://localhost:8181/swagger-ui/index.html`
* **Booking Service:** `http://localhost:9191`
* **Seat Inventory Service:** `http://localhost:9292`
* **Payment Service:** `http://localhost:9393`
* **Prometheus:** `http://localhost:9090`
* **Grafana:** `http://localhost:3000`
* **MySQL (Host Port):** `localhost:3307` (`root` / `rootpassword`)
* **Redis (Host Port):** `localhost:6379`

To tear down the stack:
```powershell
docker compose down
```

---

## Database Setup & Sample Seed Data

All services use `spring.jpa.hibernate.ddl-auto: update` with `PhysicalNamingStrategyStandardImpl`, so tables (`Booking`, `Booking_seatIds`, `seat_inventory`, `payments`) are created automatically on startup.

Connect to MySQL on `localhost:3307` (Docker) or `localhost:3306` (local) and run the seed script once `seat-inventory-service` creates `seat_inventory`:

```sql
CREATE DATABASE IF NOT EXISTS cyberactic;
USE cyberactic;

INSERT INTO seat_inventory (airlineCode, flightId, seatNumber, cabinClass, status, currentBookingId, lastUpdated) VALUES
-- Flight 101: Delta Air Lines (New York JFK -> Los Angeles LAX)
('DELTA_001', 'FLIGHT_101', '12A', 'ECONOMY', 'AVAILABLE', NULL, NOW()),
('DELTA_001', 'FLIGHT_101', '12B', 'ECONOMY', 'AVAILABLE', NULL, NOW()),
('DELTA_001', 'FLIGHT_101', '12C', 'ECONOMY', 'LOCKED', 'BOOK_20261221_001', NOW()),
('DELTA_001', 'FLIGHT_101', '2A',  'BUSINESS', 'RESERVED', 'BOOK_20261221_002', NOW()),
('DELTA_001', 'FLIGHT_101', '2B',  'BUSINESS', 'AVAILABLE', NULL, NOW()),

-- Flight 202: United Airlines (Chicago ORD -> San Francisco SFO)
('UNITED_002', 'FLIGHT_202', '14A', 'ECONOMY', 'AVAILABLE', NULL, NOW()),
('UNITED_002', 'FLIGHT_202', '14B', 'ECONOMY', 'AVAILABLE', NULL, NOW()),
('UNITED_002', 'FLIGHT_202', '14C', 'ECONOMY', 'LOCKED', 'BOOK_20261221_003', NOW()),
('UNITED_002', 'FLIGHT_202', '3A',  'BUSINESS', 'AVAILABLE', NULL, NOW()),
('UNITED_002', 'FLIGHT_202', '3B',  'BUSINESS', 'RESERVED', 'BOOK_20261221_004', NOW()),

-- Flight 303: American Airlines (Atlanta ATL -> Miami MIA)
('AMERICAN_003', 'FLIGHT_303', '18A', 'ECONOMY', 'AVAILABLE', NULL, NOW()),
('AMERICAN_003', 'FLIGHT_303', '18B', 'ECONOMY', 'LOCKED', 'BOOK_20261221_005', NOW()),
('AMERICAN_003', 'FLIGHT_303', '18C', 'ECONOMY', 'AVAILABLE', NULL, NOW()),
('AMERICAN_003', 'FLIGHT_303', '1A',  'BUSINESS', 'RESERVED', 'BOOK_20261221_006', NOW()),
('AMERICAN_003', 'FLIGHT_303', '1B',  'BUSINESS', 'AVAILABLE', NULL, NOW());

```

### Verification SQL Queries
```sql
SELECT * FROM Booking;
SELECT * FROM Booking_seatIds;
SELECT * FROM seat_inventory;
SELECT * FROM payments;
```

---

## End-to-End API Testing Guide (4 Saga Scenarios)

Send requests via **API Gateway** (`http://localhost:8080/orchestrator/...` with `Authorization: Bearer <JWT_TOKEN>`) or directly via **Booking Orchestrator Swagger UI** (`http://localhost:8181/swagger-ui/index.html`).

### Test Case 1: Happy Path (`CONFIRMED` Flight Booking)
Book two available seats (`12A`, `12B`) on `FLIGHT_101` with an amount under the `2000` payment threshold:
* **Endpoint:** `POST /orchestrator/bookings` (or `POST /bookings` on `:8181`)
* **Request Body:**
```json
{
  "flightId": "FLIGHT_101",
  "seatIds": ["12A", "12B"],
  "userId": "userA",
  "amount": 1000
}
```
* **Expected Results:**
  1. Orchestrator returns a `reservationId` (e.g., `"8f3a1c2d"`).
  2. **Booking Service (`GET /bookings/8f3a1c2d`):** Status transitions `PENDING` $\rightarrow$ `CONFIRMED` (`bookings_confirmed_total` increments).
  3. **Seat Inventory (`seat_inventory`):** `12A` and `12B` lock (`LOCKED`) and promote to `RESERVED` (`currentBookingId = '8f3a1c2d'`); Redis cache `flightSeats::FLIGHT_101` refreshes.
  4. **Payments (`payments`):** Record saved with `status = 'COMPLETED'` and a generated `transactionId`.

### Test Case 2: Seat Unavailable Failure (Step 1 Rollback)
Attempt to book seat `12C` on `FLIGHT_101`, which is already `LOCKED`:
* **Endpoint:** `POST /orchestrator/bookings`
* **Request Body:**
```json
{
  "flightId": "FLIGHT_101",
  "seatIds": ["12C"],
  "userId": "userA",
  "amount": 500
}
```
* **Expected Results:**
  1. `seat-inventory-service` rejects the lock (`reserved = false`).
  2. `payment-service` is never invoked (no row added to `payments`).
  3. **Booking Service (`GET /bookings/{reservationId}`):** Status updates `PENDING` $\rightarrow$ `FAILED` (`bookings_failed_total` increments).

### Test Case 3: Payment Declined Compensation (Step 2 Rollback)
Book an available seat (`18A`) on `FLIGHT_303` with `amount > 2000` to trigger a simulated card decline:
* **Endpoint:** `POST /orchestrator/bookings`
* **Request Body:**
```json
{
  "flightId": "FLIGHT_303",
  "seatIds": ["18A"],
  "userId": "PaymentFailed",
  "amount": 3000
}
```
* **Expected Results:**
  1. `seat-inventory-service` initially locks `18A`.
  2. `payment-service` declines the charge (`amount > 2000`), saves `status = 'FAILED'`, and publishes a failure event.
  3. **Seat Inventory (`seat_inventory`):** Compensating transaction releases `18A` back to `AVAILABLE` (`currentBookingId = NULL`).
  4. **Booking Service (`GET /bookings/{reservationId}`):** Status updates to `FAILED`.

### Test Case 4: Cancel & Refund a Confirmed Booking (Full Compensation)
Cancel the confirmed booking created in Test Case 1 using its `reservationId`:
* **Endpoint:** `POST /orchestrator/bookings/cancel` (or `POST /bookings/cancel` on `:8181`)
* **Request Body:**
```json
{
  "reservationId": "8f3a1c2d",
  "flightId": "FLIGHT_101",
  "seatIds": ["12A", "12B"],
  "userId": "userA",
  "amount": 1000
}
```
* **Expected Sequential Compensation:**
  1. **Payments (`payments`):** Original payment updates `COMPLETED` $\rightarrow$ `REFUNDED`.
  2. **Seat Inventory (`seat_inventory`):** Seats `12A` and `12B` release back to `AVAILABLE` (`currentBookingId = NULL`).
  3. **Booking Service (`GET /bookings/8f3a1c2d`):** Status updates `CONFIRMED` $\rightarrow$ `CANCELLED` (`bookings_cancelled_total` increments).

---

## Running Unit Tests

JUnit 5 + Mockito + Micrometer `SimpleMeterRegistry` unit tests are included across all core services (`BookingServiceTest`, `SeatInventoryServiceTest`, `PaymentServiceTest`, and `FlightBookingOrchestratorTest`):

```powershell
mvn test -f booking-service/pom.xml -Dspring.cloud.config.enabled=false -Deureka.client.enabled=false
mvn test -f seat-inventory-service/pom.xml -Dspring.cloud.config.enabled=false -Deureka.client.enabled=false
mvn test -f payment-service/pom.xml -Dspring.cloud.config.enabled=false -Deureka.client.enabled=false
mvn test -f booking-orchestrator/pom.xml -Dspring.cloud.config.enabled=false -Deureka.client.enabled=false

```
