# Event-Driven Notification Service

A robust, fault-tolerant, and highly scalable backend notification service designed using event-driven architecture. The service processes message notifications asynchronously with guaranteed exactly-once processing (idempotency), resilient retry policies featuring exponential backoff, and a dedicated dead-letter queue (DLQ) for auditing unprocessable events.

Built with **Node.js (Express & CommonJS)**, **RabbitMQ**, and **MySQL**.

## Demo

Watch the demo video: [Demo Video](https://youtu.be/IZaX2UtaikE)

---

## 🛠️ Tech Stack & Infrastructure

- **Runtime Environment**: Node.js (v20)
- **Web Framework**: Express
- **Message Broker**: RabbitMQ (v3)
- **Database Storage**: MySQL (v8.0)
- **Test Framework**: Jest & Supertest
- **Logging Utility**: Winston (Structured JSON Console logs)

---

## 📡 System Architecture Overview

The system implements a decoupled **Producer-Consumer pattern**:

1. **Producer**: An API endpoint `POST /api/v1/publish-notification-event` accepts client notifications, validates payload requirements, and publishes messages to the exchange.
2. **Message Broker (RabbitMQ)**:
   - Configures a durable Exchange (`notification_events.exchange`) and binds it to the Main Queue (`notification_events`).
   - Configures a Dead Letter Queue (`notification_dead_letter_queue`) and Exchange (`notification_dead_letter.exchange`) to hold poison pills and permanently failed messages.
   - Declares specialized **TTL Delay Queues** for backoff retries (`notification_events.retry.1s`, `notification_events.retry.5s`, `notification_events.retry.25s`) which dead-letter expired messages back to the main exchange.
3. **Consumer**: Subscribes to the main queue, executes database-backed checks for idempotency, simulated dispatches, handles transient failures, and manages routing.
4. **Database (MySQL)**: Encapsulates processing states in `processed_events` and records delivery traces in `notification_logs`.

```
                    +------------------------------------+
                    |             REST Client            |
                    +-----------------+------------------+
                                      |
                                      | HTTP POST
                                      v
                    +------------------------------------+
                    |           Express Publisher        |
                    +-----------------+------------------+
                                      |
                                      | amqplib
                                      v
                    +------------------------------------+
                    |     notification_events.exchange   |
                    +-----------------+------------------+
                                      |
                                      | routing key: notification.event
                                      v
                    +------------------------------------+
                    |         notification_events        |
                    +-----------------+------------------+
                                      |
                                      | Consume
                                      v
+------------------+        +-------------------+        +--------------------+
|  MySQL Database  |<------>|    Consumer App   |------->|   Mock Dispatch    |
|                  |        |                   |        |   Gateway (API)    |
+------------------+        +---------+---------+        +--------------------+
                                      |
                         Transient    |    Exhausted /
                           Error      |   Permanent Error
                                      v
                                    [Routing Options]
                                      |
                +---------------------+---------------------+
                |                                           |
                v                                           v
+-------------------------------+           +-------------------------------+
|  notification_events.retry.*  |           |  notification_dead_letter     |
|         (TTL Delay)           |           |          (DLQ)                |
+---------------+---------------+           +---------------+---------------+
                |                                           |
                | Expire                                    | Manual
                v                                           v Auditing
+-------------------------------+           +-------------------------------+
|  notification_events.exchange |           |      Problem Inspection       |
+-------------------------------+           +-------------------------------+
```

---

## 🚀 Setup & Execution

### Prerequisites
- Docker & Docker Compose installed on your host machine.

### Run Ecosystem
1. Clone the repository and navigate to the directory:
   ```bash
   cd Event-Driven-Notification-Service
   ```
2. Build and start all services:
   ```bash
   docker compose up -d --build
   ```
3. Verify running status. All containers should be `healthy`:
   ```bash
   docker compose ps
   ```

To view real-time log traces:
```bash
docker compose logs -f notification_service
```

---

## 📖 API Documentation

### Publish Event
Publishes a notification event to the message broker.

- **Method**: `POST`
- **Path**: `/api/v1/publish-notification-event`
- **Headers**: `Content-Type: application/json`
- **Request Body**:
  ```json
  {
    "event_id": "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
    "type": "email",
    "recipient": "customer@domain.com",
    "payload": {
      "subject": "Order Shipped",
      "body": "Your order #10293 has left the warehouse!"
    },
    "timestamp": "2026-06-19T10:14:18Z"
  }
  ```
- **Response**:
  - `202 Accepted` (Published to Broker)
    ```json
    {
      "status": "Accepted",
      "message": "Notification event published successfully",
      "event_id": "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d"
    }
    ```
  - `400 Bad Request` (Validation Failed)
    ```json
    {
      "error": "Bad Request",
      "message": "Validation failed",
      "details": ["event_id must be a valid UUID", "type must be one of: email, sms, push"]
    }
    ```
  - `500 Internal Error` (Connection Failure)

### Service Health Status
- **Method**: `GET`
- **Path**: `/health`
- **Response**:
  - `200 OK` (Healthy)
    ```json
    {
      "status": "healthy",
      "database": "connected",
      "queue": "connected",
      "timestamp": "2026-06-19T10:14:18.000Z"
    }
    ```
  - `503 Service Unavailable` (One or more services disconnected)

---

## 🛡️ Core Resiliency Patterns

### 1. Idempotency (Exactly-Once Semantics)
To prevent duplicate processing of messages, the consumer tracks the status of each `event_id` in a MySQL table `processed_events` featuring a `PRIMARY KEY` constraint on `event_id`.
- When a message is consumed, the service inserts it with status `PROCESSING`.
- If a duplicate entry arrives, the database throws a unique key violation. The service queries the event:
  - If status is `COMPLETED`, the duplicate message is safely acknowledged and discarded.
  - If status is `PROCESSING`, the message is requeued (with a 500ms sleep throttle) since another worker is handling it.
  - If status is `FAILED`, the service resets the status back to `PROCESSING` atomically and retries the process.
- **Stuck Lock Reclamation**: If a worker crashes while processing, the message status remains stuck as `PROCESSING`. When redelivered, the service checks the `updated_at` timestamp. If it is older than **1 minute**, the service atomically overrides the lock and takes over processing.

### 2. Exponential Backoff Retries
If the dispatch gateway encounters a transient failure (e.g., temporary API gateway timeouts):
- The service increments the `x-retry-count` header.
- If below the threshold (max retries = 3), it publishes the message to the `notification_events.retry.exchange` with a routing key mapped to a specific delay queue:
  - **Attempt 1**: `retry.1` routing key $\rightarrow$ Delay queue `notification_events.retry.1s` (TTL: 1s).
  - **Attempt 2**: `retry.2` routing key $\rightarrow$ Delay queue `notification_events.retry.5s` (TTL: 5s).
  - **Attempt 3**: `retry.3` routing key $\rightarrow$ Delay queue `notification_events.retry.25s` (TTL: 25s).
- Once the message TTL expires, RabbitMQ automatically routes it back to the main exchange `notification_events.exchange` to be re-consumed.
- Before routing to a retry queue, the event state in `processed_events` is temporarily set to `FAILED` so that it can be cleanly re-locked when consumed again.

### 3. Dead Letter Queue (DLQ)
Messages that fail processing because of:
- **Permanent Errors** (e.g. invalid recipient address format).
- **Max Retry Exhaustion** (failed all 3 retry cycles).
- **Poison Pills** (malformed JSON format that cannot be parsed).

Are immediately routed to the `notification_dead_letter_queue` via the `notification_dead_letter.exchange` with status `DLQ_MOVED` logged to the audit tables, allowing developers to manually inspect, debug, and reprocess them safely.

---

## 🧪 Testing

Both unit tests (with isolated mocks) and end-to-end integration tests (asserting database records and message queue delays) are fully automated.

### Run Tests Inside the Container (Recommended)
Run this command on your host shell. It executes the test suite in the exact containerized environment:
```bash
docker compose exec notification_service npm test
```

### Run Tests on Host Machine
Ensure you have Node.js and dependencies installed (`npm install`), a local MySQL running on port `3307`, and RabbitMQ on port `5672`:
```bash
npm test
```

---

## 🔧 Troubleshooting

- **Docker Port conflicts (MySQL)**:
  If host port `3306` is already occupied, the MySQL container is mapped to host port `3307` in `docker-compose.yml`. You can connect to your container's MySQL database from your host shell using:
  ```bash
  mysql -h 127.0.0.1 -P 3307 -u root -p
  ```
- **RabbitMQ Management Dashboard**:
  Access the RabbitMQ UI at [http://localhost:15672](http://localhost:15672) using credentials `guest` / `guest` to inspect exchange topologies, message traffic rates, and queue contents in real-time.
- **Graceful Shutdown**:
  When stopping the application, the service traps `SIGINT` / `SIGTERM` signals. It cancels the active queue subscription, stops accepting HTTP traffic, allows a **3-second grace period** for in-flight tasks to complete execution, and gracefully closes DB and MQ pools without losing messages.
