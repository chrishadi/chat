# JavaFX Kafka Chat

Simple JavaFX chat client that uses Apache Kafka as a message bus. This repository is a minimal example to run a local Confluent Kafka broker with schema-registry and a JavaFX client that publishes/subscribes to a single topic `javafx-chat`.

Requirements
- Java 21+
- Gradle wrapper (project includes Gradle build)
- Docker & Docker Compose (to run Kafka locally)

Quick start

1. Start Kafka locally (from repository root):

```powershell
docker compose up -d
```

2. Run the app (multiple instances will chat through Kafka):

```powershell
.\gradlew run
```

Notes and patterns discovered in this project
- Uses JavaFX `Application` as a single-window client in `com.example.chat.ChatApp`.
- `KafkaClient` encapsulates a simple producer and consumer. It subscribes to topic `javafx-chat` and uses the same Kafka bootstrap `localhost:9092` configured in `ChatApp`.
- No server process — Kafka is the message bus. This keeps the server role minimal and distributed.

Potential next steps
- Customize the app based on your preference.
