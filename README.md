# Kafka Event-Driven Microservices Platform

This project demonstrates a **Kafka-based event-driven architecture** using **Spring Boot 3.4.4**, **Java 17**, and **Gradle (Groovy DSL)** with three microservices:

## Kafka Topics
- `user.registered` (JSON payload)

## Microservice Communication
Via Kafka events (event-driven architecture).

## Run Locally
Instructions to set up Kafka on Windows (non-Docker) will be added.

## Requirements
- Java 17
- Gradle 8.x
- Kafka (locally running)

- `user-service` → Kafka **producer**
- `course-service` → Kafka **consumer**
- `notification-service` → Kafka **consumer**

Built for GitHub portfolio, real-world readiness, and demoing **Kafka fan-out, transactions, and microservice communication**.

---

## 🧩 Microservices Overview

| Service              | Description                                  | Kafka Role          | Port |
|----------------------|----------------------------------------------|----------------------|------|
| `user-service`       | Registers users & publishes events           | Producer (tx-enabled)| 9093 |
| `course-service`     | Auto-enrolls users in default course         | Consumer (Group A)   | 9092 |
| `notification-service` | Sends welcome notifications (mocked)     | Consumer (Group B)   | 9095 |

---

## 🔁 Kafka Event Flow

### Topic: `user.registered`

1. Client sends a `POST /api/users/register` request to `user-service`.
2. `user-service`:
    - Saves user to DB
    - Publishes a `UserRegisteredEvent` to topic `user.registered`
    - Both steps are wrapped in a **transaction**
3. `course-service` consumes the event (consumer group: `course-service-group`) and:
    - Enrolls the user into a default course
4. `notification-service` also consumes the same event (consumer group: `notification-service-group`) and:
    - Logs a welcome message (simulated notification)

### 🔥 Kafka Fan-Out Pattern

Even though there’s only **one event**, both `course-service` and `notification-service` get it **independently** because they are in different consumer groups.

---

## 📂 Project Structure
kafka-event-driven-platform/
```aiignore
kafka-event-driven-platform/
├── user-service/ # Kafka producer (transactional)
├── course-service/ # Kafka consumer (enrollment logic)
├── notification-service/ # Kafka consumer (notifications)
├── build.gradle # Root Gradle
├── settings.gradle # Includes submodules
└── README.md # You're here
```


---

##  How to Set Up Kafka on Windows (No Docker)

### 1.  Download Apache Kafka
Get the latest version from:  
👉 https://kafka.apache.org/downloads  
Extract to `C:\kafka`

---

### 2. Start Zookeeper
```bash
cd C:\kafka
.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties
```

### 3.  Start Kafka Broker
Open new terminal:
```bash
cd C:\kafka
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

### 4. Create Topic
Open new terminal:
```bash
cd C:\kafka
.\bin\windows\kafka-topics.bat --create --topic user.registered --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### 5. Test CLI Tools (optional)
List Topics
```bash
.\bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092
```

### 6.Console Producer:
Open new terminal for console producer:
```bash
.\bin\windows\kafka-console-producer.bat --broker-list localhost:9092 --topic user.registered
```

### 7.Console Consumer:
Open new terminal for console Consumer:
```bash
.\bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic user.registered --from-beginning

```

---

### API Endpoint
* Register a new user
> POST http://localhost:8081/api/users
* Request Body
```aiignore
{
  "name": "Ankit",
  "email": "ankit@example.com"
}

``` 

---
## Kafka Patterns Demonstrated
| Pattern                         | Explanation                                                  |
| ------------------------------- | ------------------------------------------------------------ |
| **Producer Transaction**        | `user-service` wraps DB insert + Kafka send in a transaction |
| **Multiple Consumers**          | Both consumers receive the same event using different groups |
| **Fan-Out / Publish-Subscribe** | One event broadcasted to multiple independent services       |
| **Consumer Group Isolation**    | Each service has its own group ID                            |

---
## Future Enhancements
* Retry + DLQ handling for failed consumers 
* Schema validation (Avro or JSON Schema)
* Spring Security + Swagger UI 
* Kafka Streams / KSQL integration 
* External DB (PostgreSQL, MySQL)