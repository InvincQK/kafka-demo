# 🎓 Kafka Demo Lab

> Interactive learning project để nắm vững Apache Kafka qua **10 scenarios thực tế** — từ cơ bản đến xử lý lỗi nâng cao.

![Java](https://img.shields.io/badge/Java-21-orange?logo=openjdk)
![Spring Boot](https://img.shields.io/badge/Spring_Boot-4.0.6-green?logo=springboot)
![Apache Kafka](https://img.shields.io/badge/Kafka-4.0_(KRaft)-blue?logo=apachekafka)
![License](https://img.shields.io/badge/License-MIT-yellow)

---

## ✨ Tính năng

- **10 demo scenarios** từ gửi/nhận cơ bản đến exactly-once, poison pill, idempotency
- **Frontend Dashboard** realtime với SSE — trigger scenario & xem log trực tiếp trên browser
- **Kafka KRaft mode** — không cần Zookeeper, chạy 1 lệnh Docker duy nhất
- **Kafka UI** tích hợp sẵn tại `localhost:8090` để inspect topics, consumer groups, messages
- **Comment chi tiết** trong source code — mỗi class đều có giải thích WHY, không chỉ WHAT

---

## 🚀 Quick Start

### Yêu cầu

| Tool | Version |
|------|---------|
| Java | 21+ |
| Docker Desktop | Bản mới nhất |
| Maven | Đi kèm wrapper (`mvnw`) |

### 3 bước khởi động

```bash
# 1. Clone & vào thư mục project
cd d:\DEV\source-code\Study\demo-kafka

# 2. Khởi động Kafka (đợi ~20-30s cho Kafka sẵn sàng)
docker compose up -d

# 3. Chạy Spring Boot app
./mvnw spring-boot:run
```

### Mở trên browser

| URL | Mô tả |
|-----|-------|
| [http://localhost:8080](http://localhost:8080) | 🎛️ **Demo Dashboard** — trigger scenarios & xem realtime logs |
| [http://localhost:8090](http://localhost:8090) | 📊 **Kafka UI** — inspect topics, partitions, consumer groups |

---

## 📋 10 Scenarios

### ⚡ Nhóm 1: Kafka Cung Cấp Sẵn Cơ Chế Xử Lý

| # | Scenario | Key Concepts | Quan sát gì? |
|---|----------|-------------|---------------|
| 01 | **Basic Produce / Consume** | `KafkaTemplate`, `@KafkaListener`, `CompletableFuture` | Message gửi → nhận OK, xem partition/offset |
| 02 | **Consumer Group & Rebalancing** | `groupId`, partition assignment, concurrency | Messages phân bố đều vào 3 partitions |
| 03 | **Deserialization Error** | `ErrorHandlingDeserializer`, `JsonDeserializer` | Invalid message bị skip, consumer không crash |
| 04 | **Retry & Dead Letter Topic** | `DefaultErrorHandler`, `DeadLetterPublishingRecoverer`, `FixedBackOff` | Retry 3 lần → message vào topic `.DLT` |
| 05 | **Delivery Semantics** | `AckMode.RECORD`, `AckMode.MANUAL`, Kafka Transactions | So sánh at-least-once vs exactly-once |

### 🔧 Nhóm 2: Phải Tự Xử Lý Thủ Công

| # | Scenario | Key Concepts | Quan sát gì? |
|---|----------|-------------|---------------|
| 06 | **Poison Pill** | Manual validation, skip-on-fail pattern | Poison message bị detect & skip, consumer không bị stuck |
| 07 | **Duplicate / Idempotency** | Idempotent consumer pattern, `ConcurrentHashMap` | Cùng message gửi 5 lần, chỉ xử lý 1 lần |
| 08 | **Message Ordering** | Partition key, sequence tracking | Cùng key → cùng partition → đúng thứ tự |
| 09 | **Backpressure / Consumer Lag** | Slow consumer, `idleBetweenPolls`, throughput metrics | Producer burst 50 msg, consumer ~2 msg/s → lag tăng |
| 10 | **Schema Evolution** | Backward / forward compatibility, graceful degradation | V1 consumer nhận V2 message → xử lý graceful |

---

## 🏗️ Kiến trúc Project

```
demo-kafka/
├── docker-compose.yml                 # Kafka KRaft + Kafka UI
├── pom.xml                            # Dependencies
└── src/main/
    ├── java/me/khanhtq/demokafka/
    │   ├── DemoKafkaApplication.java
    │   │
    │   ├── config/
    │   │   ├── KafkaConfig.java           # Producer/Consumer factories, Error handlers
    │   │   └── KafkaTopicConfig.java      # Topic definitions (10 topics)
    │   │
    │   ├── dto/
    │   │   ├── OrderEvent.java            # Main event (Java Record)
    │   │   ├── OrderEventV2.java          # Schema evolution variant
    │   │   └── LogEvent.java              # SSE log event wrapper
    │   │
    │   ├── producer/
    │   │   └── KafkaProducerService.java  # Tất cả producer methods
    │   │
    │   ├── consumer/                      # Mỗi scenario 1 consumer class
    │   │   ├── BasicConsumer.java
    │   │   ├── ConsumerGroupDemo.java
    │   │   ├── RetryDltConsumer.java
    │   │   ├── DeliverySemanticConsumer.java
    │   │   ├── PoisonPillConsumer.java
    │   │   ├── IdempotentConsumer.java
    │   │   ├── OrderingConsumer.java
    │   │   ├── BackpressureConsumer.java
    │   │   └── SchemaEvolutionConsumer.java
    │   │
    │   ├── controller/
    │   │   ├── DemoController.java        # REST endpoints trigger scenarios
    │   │   └── SseController.java         # SSE realtime log stream
    │   │
    │   └── service/
    │       ├── EventLogService.java       # SSE broadcasting service
    │       └── IdempotencyService.java    # Idempotent consumer store
    │
    └── resources/
        ├── application.yml                # Kafka + app config
        └── static/
            ├── index.html                 # Dashboard UI
            ├── style.css                  # Dark theme design
            └── app.js                     # SSE client + API calls
```

---

## 🔑 Key Concepts Cheat Sheet

### Producer
```java
// Gửi message cơ bản (async)
kafkaTemplate.send(topic, key, value)
    .thenAccept(result -> log.info("Sent to partition={}", result.getRecordMetadata().partition()))
    .exceptionally(ex -> { log.error("Failed", ex); return null; });

// Gửi trong transaction (exactly-once)
kafkaTemplate.executeInTransaction(ops -> {
    ops.send(topic1, key, value1);
    ops.send(topic2, key, value2);
    return null; // atomic commit
});
```

### Consumer
```java
// Basic consumer
@KafkaListener(topics = "my-topic", groupId = "my-group")
public void consume(ConsumerRecord<String, MyEvent> record) {
    // record.key(), record.value(), record.partition(), record.offset()
}

// Manual acknowledgment
@KafkaListener(topics = "my-topic", containerFactory = "manualAckContainerFactory")
public void consume(ConsumerRecord<String, MyEvent> record, Acknowledgment ack) {
    process(record.value());
    ack.acknowledge(); // commit offset chỉ khi thành công
}
```

### Error Handling
```java
// Retry 3 lần, mỗi lần cách 1s, sau đó gửi vào DLT
DefaultErrorHandler handler = new DefaultErrorHandler(
    new DeadLetterPublishingRecoverer(kafkaTemplate),
    new FixedBackOff(1000L, 3)
);
```

### Idempotent Consumer
```java
if (!processedIds.add(messageId)) {
    log.warn("Duplicate! Skipping: {}", messageId);
    return; // SKIP
}
// First-time processing...
```

---

## ⚙️ Cấu hình quan trọng

### `application.yml` highlights

```yaml
spring.kafka:
  consumer:
    # Tắt auto-commit → kiểm soát offset thủ công
    enable-auto-commit: false
    # Dùng ErrorHandlingDeserializer → không crash khi message format sai
    value-deserializer: ErrorHandlingDeserializer
    # Delegate cho JsonDeserializer thực sự parse JSON
    properties:
      spring.deserializer.value.delegate.class: JsonDeserializer

  producer:
    # Idempotent producer → Kafka đảm bảo không gửi duplicate ở broker level
    properties:
      enable.idempotence: true
    acks: all  # Đợi tất cả replicas xác nhận
```

### Docker Compose highlights

```yaml
# KRaft mode — KHÔNG cần Zookeeper
KAFKA_PROCESS_ROLES: broker,controller
KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093

# Tắt auto-create topics → phải khai báo trước (best practice)
KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
```

---

## 🧪 Test từng Scenario bằng cURL

```bash
# 1. Basic
curl -X POST "http://localhost:8080/api/demo/basic?message=HelloKafka"

# 2. Consumer Group (gửi 10 messages)
curl -X POST "http://localhost:8080/api/demo/consumer-group?count=10"

# 3. Deserialization Error
curl -X POST http://localhost:8080/api/demo/deserialization-error

# 4. Retry + DLT (message sẽ fail)
curl -X POST "http://localhost:8080/api/demo/retry-dlt?willFail=true"

# 5a. At-Least-Once
curl -X POST http://localhost:8080/api/demo/delivery/at-least-once

# 5b. Transactional (Exactly-Once)
curl -X POST "http://localhost:8080/api/demo/delivery/transactional?count=3"

# 6. Poison Pill
curl -X POST http://localhost:8080/api/demo/poison-pill

# 7. Idempotent (gửi duplicate 5 lần)
curl -X POST "http://localhost:8080/api/demo/idempotent?duplicateCount=5"

# 8. Ordering
curl -X POST "http://localhost:8080/api/demo/ordering?steps=5"

# 9. Backpressure (burst 50 messages)
curl -X POST "http://localhost:8080/api/demo/backpressure?count=50"

# 10. Schema Evolution
curl -X POST http://localhost:8080/api/demo/schema-evolution
```

---

## 🛑 Dừng dịch vụ

```bash
# Dừng Spring Boot
Ctrl+C

# Dừng Kafka containers
docker compose down

# Dừng + xóa toàn bộ data
docker compose down -v
```

---

## 📚 Tài liệu tham khảo

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Spring for Apache Kafka Reference](https://docs.spring.io/spring-kafka/reference/)
- [Kafka: The Definitive Guide (O'Reilly)](https://www.confluent.io/resources/kafka-the-definitive-guide-v2/)
- [Confluent Developer Tutorials](https://developer.confluent.io/)

---

## 📝 License

MIT — Tự do sử dụng cho mục đích học tập.
