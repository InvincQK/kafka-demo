package me.khanhtq.demokafka.producer;

import me.khanhtq.demokafka.dto.OrderEvent;
import me.khanhtq.demokafka.dto.OrderEventV2;
import me.khanhtq.demokafka.service.EventLogService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Kafka Producer Service - nơi gửi message vào các topics.
 * 
 * KEY CONCEPTS:
 * - KafkaTemplate: Spring abstraction cho Kafka Producer
 * - send() trả về CompletableFuture → async by default
 * - Callback pattern: thenAccept / exceptionally để xử lý kết quả
 * - Partition key: quyết định message vào partition nào (quan trọng cho
 * ordering)
 */
@Service
public class KafkaProducerService {

        private static final Logger log = LoggerFactory.getLogger(KafkaProducerService.class);

        private final KafkaTemplate<String, Object> kafkaTemplate;
        private final KafkaTemplate<String, Object> transactionalKafkaTemplate;
        private final EventLogService eventLogService;

        @Value("${app.kafka.topics.basic}")
        private String basicTopic;
        @Value("${app.kafka.topics.consumer-group}")
        private String consumerGroupTopic;
        @Value("${app.kafka.topics.retry-dlt}")
        private String retryDltTopic;
        @Value("${app.kafka.topics.delivery}")
        private String deliveryTopic;
        @Value("${app.kafka.topics.poison-pill}")
        private String poisonPillTopic;
        @Value("${app.kafka.topics.idempotent}")
        private String idempotentTopic;
        @Value("${app.kafka.topics.ordering}")
        private String orderingTopic;
        @Value("${app.kafka.topics.backpressure}")
        private String backpressureTopic;
        @Value("${app.kafka.topics.schema-evolution}")
        private String schemaEvolutionTopic;
        @Value("${app.kafka.topics.transactional}")
        private String transactionalTopic;

        public KafkaProducerService(
                        KafkaTemplate<String, Object> kafkaTemplate,
                        @Qualifier("transactionalKafkaTemplate") KafkaTemplate<String, Object> transactionalKafkaTemplate,
                        EventLogService eventLogService) {
                this.kafkaTemplate = kafkaTemplate;
                this.transactionalKafkaTemplate = transactionalKafkaTemplate;
                this.eventLogService = eventLogService;
        }

        // ==================== SCENARIO 1: Basic Produce ====================

        /**
         * Gửi message đơn giản nhất.
         * KafkaTemplate.send() trả về CompletableFuture<SendResult>
         * → Dùng callback để biết message đã gửi thành công hay chưa.
         */
        public void sendBasicMessage(String message) {
                String key = UUID.randomUUID().toString().substring(0, 8);
                OrderEvent event = OrderEvent.of(key, "Customer-" + key, message, 1, 99.99);

                CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(basicTopic, key, event);

                future.thenAccept(result -> {
                        var metadata = result.getRecordMetadata();
                        eventLogService.success("basic", "Producer",
                                        String.format("✅ Sent to partition=%d, offset=%d | key=%s",
                                                        metadata.partition(), metadata.offset(), key));
                }).exceptionally(ex -> {
                        eventLogService.error("basic", "Producer",
                                        "❌ Failed to send: " + ex.getMessage());
                        return null;
                });
        }

        // ==================== SCENARIO 2: Consumer Group Demo ====================

        /**
         * Gửi nhiều messages để demo consumer group rebalancing.
         * Mỗi message có key khác nhau → phân bố đều vào các partitions.
         */
        public void sendConsumerGroupMessages(int count) {
                eventLogService.info("consumer-group", "Producer",
                                String.format("📤 Sending %d messages to topic with 3 partitions...", count));

                for (int i = 0; i < count; i++) {
                        String key = "order-" + i;
                        OrderEvent event = OrderEvent.of(key, "Customer-" + i, "Product-" + (i % 5), i + 1,
                                        50.0 * (i + 1));

                        kafkaTemplate.send(consumerGroupTopic, key, event)
                                        .thenAccept(result -> {
                                                var md = result.getRecordMetadata();
                                                eventLogService.info("consumer-group", "Producer",
                                                                String.format("Sent key=%s → partition=%d", key,
                                                                                md.partition()));
                                        });
                }
        }

        // ==================== SCENARIO 3: Deserialization Error ====================

        /**
         * Gửi message với format sai (raw string thay vì JSON object).
         * Consumer dùng JsonDeserializer sẽ không parse được →
         * ErrorHandlingDeserializer xử lý.
         */
        public void sendPoisonData() {
                // Gửi 1 message bình thường trước
                OrderEvent validEvent = OrderEvent.of("valid-1", "ValidCustomer", "ValidProduct", 1, 10.0);
                kafkaTemplate.send(poisonPillTopic, "valid", validEvent);
                eventLogService.info("deserialization", "Producer", "Sent valid message first");

                // Gửi raw string (invalid JSON for OrderEvent deserializer)
                kafkaTemplate.send(poisonPillTopic, "invalid", "THIS_IS_NOT_VALID_JSON!!!");
                eventLogService.warn("deserialization", "Producer",
                                "⚠️ Sent invalid (non-JSON) message - ErrorHandlingDeserializer should handle this");

                // Gửi thêm message bình thường sau
                OrderEvent anotherValid = OrderEvent.of("valid-2", "AnotherCustomer", "AnotherProduct", 2, 20.0);
                kafkaTemplate.send(poisonPillTopic, "valid-after", anotherValid);
                eventLogService.info("deserialization", "Producer", "Sent another valid message after poison data");
        }

        // ==================== SCENARIO 4: Retry + DLT ====================

        /**
         * Gửi message sẽ gây lỗi khi consumer xử lý.
         * Consumer sẽ throw exception → DefaultErrorHandler retry 3 lần → DLT.
         */
        public void sendRetryMessage(boolean willFail) {
                String id = UUID.randomUUID().toString().substring(0, 8);
                String status = willFail ? "FORCE_ERROR" : "CREATED";
                OrderEvent event = new OrderEvent(id, "RetryCustomer", "RetryProduct", 1, 100.0, status,
                                java.time.LocalDateTime.now());

                kafkaTemplate.send(retryDltTopic, id, event);
                eventLogService.info("retry-dlt", "Producer",
                                String.format("📤 Sent message id=%s status=%s (willFail=%s)", id, status, willFail));
        }

        // ==================== SCENARIO 5: Delivery Semantics ====================

        /**
         * Gửi message vào delivery topic cho at-least-once / manual ack demo.
         */
        public void sendBasicDeliveryMessage(OrderEvent event) {
                kafkaTemplate.send(deliveryTopic, event.id(), event);
                eventLogService.info("delivery", "Producer",
                                String.format("📤 Sent delivery message: id=%s", event.id()));
        }

        /**
         * Demo exactly-once bằng Kafka Transactions.
         * executeInTransaction đảm bảo tất cả operations trong block là atomic.
         */
        public void sendTransactional(int count) {
                eventLogService.info("delivery", "Producer", "🔄 Starting transactional send...");

                transactionalKafkaTemplate.executeInTransaction(ops -> {
                        for (int i = 0; i < count; i++) {
                                String key = "tx-" + i;
                                OrderEvent event = OrderEvent.of(key, "TxCustomer-" + i, "TxProduct", 1, 50.0);
                                ops.send(transactionalTopic, key, event);
                                eventLogService.info("delivery", "Producer",
                                                String.format("Sent in transaction: key=%s", key));
                        }
                        return null;
                });

                eventLogService.success("delivery", "Producer",
                                String.format("✅ Transaction committed. %d messages sent atomically.", count));
        }

        // ==================== SCENARIO 6: Poison Pill ====================

        /**
         * Gửi message hợp lệ xen kẽ message gây crash consumer liên tục.
         * Khác với deserialization error - ở đây consumer CÓ THỂ parse message
         * nhưng business logic throw exception mỗi lần xử lý.
         */
        public void sendPoisonPillMessages() {
                // Message bình thường
                kafkaTemplate.send(poisonPillTopic, "normal-1",
                                OrderEvent.of("pp-1", "NormalCustomer", "GoodProduct", 1, 50.0));
                eventLogService.info("poison-pill", "Producer", "Sent normal message #1");

                // Poison pill - sẽ throw exception mỗi lần xử lý
                kafkaTemplate.send(poisonPillTopic, "poison",
                                new OrderEvent("pp-poison", "PoisonCustomer", "POISON_PRODUCT", -999, -1.0, "POISON",
                                                java.time.LocalDateTime.now()));
                eventLogService.warn("poison-pill", "Producer", "☠️ Sent POISON PILL message!");

                // Message bình thường sau poison pill
                kafkaTemplate.send(poisonPillTopic, "normal-2",
                                OrderEvent.of("pp-2", "NormalCustomer2", "GoodProduct2", 2, 100.0));
                eventLogService.info("poison-pill", "Producer", "Sent normal message #2 (after poison pill)");
        }

        // ==================== SCENARIO 7: Idempotent ====================

        /**
         * Gửi cùng 1 message nhiều lần để demo duplicate.
         * Consumer cần tự kiểm tra bằng IdempotencyService.
         */
        public void sendDuplicateMessages(int duplicateCount) {
                String fixedId = "IDEMPOTENT-" + UUID.randomUUID().toString().substring(0, 6);
                OrderEvent event = OrderEvent.of(fixedId, "IdempotentCustomer", "UniqueProduct", 1, 200.0);

                eventLogService.info("idempotent", "Producer",
                                String.format("📤 Sending same message %d times (id=%s)...", duplicateCount, fixedId));

                for (int i = 0; i < duplicateCount; i++) {
                        kafkaTemplate.send(idempotentTopic, fixedId, event);
                        eventLogService.info("idempotent", "Producer",
                                        String.format("Sent duplicate #%d: id=%s", i + 1, fixedId));
                }
        }

        // ==================== SCENARIO 8: Message Ordering ====================

        /**
         * Gửi messages có sequence number với CÙNG partition key.
         * → Tất cả vào cùng 1 partition → Consumer nhận đúng thứ tự.
         * 
         * Nếu key khác nhau → messages vào partition khác nhau → MẤT THỨ TỰ.
         */
        public void sendOrderedMessages(String orderId, int count) {
                eventLogService.info("ordering", "Producer",
                                String.format("📤 Sending %d ordered messages for orderId=%s (same partition key)",
                                                count, orderId));

                for (int i = 1; i <= count; i++) {
                        String status = switch (i) {
                                case 1 -> "CREATED";
                                case 2 -> "PAID";
                                case 3 -> "PROCESSING";
                                case 4 -> "SHIPPED";
                                case 5 -> "DELIVERED";
                                default -> "STEP-" + i;
                        };

                        OrderEvent event = new OrderEvent(orderId, "OrderCustomer", "OrderProduct", i, 100.0 * i,
                                        status,
                                        java.time.LocalDateTime.now());

                        // CÙNG key = orderId → cùng partition → đảm bảo thứ tự
                        kafkaTemplate.send(orderingTopic, orderId, event)
                                        .thenAccept(result -> {
                                                var md = result.getRecordMetadata();
                                                eventLogService.info("ordering", "Producer",
                                                                String.format("Sent step %d [%s] → partition=%d, offset=%d",
                                                                                event.quantity(), event.status(),
                                                                                md.partition(), md.offset()));
                                        });
                }
        }

        // ==================== SCENARIO 9: Backpressure ====================

        /**
         * Gửi rất nhiều messages nhanh để tạo consumer lag.
         * Consumer xử lý chậm (sleep) → lag tăng dần.
         */
        public void sendBurstMessages(int count) {
                eventLogService.info("backpressure", "Producer",
                                String.format("🚀 Burst sending %d messages rapidly...", count));

                for (int i = 0; i < count; i++) {
                        String key = "burst-" + i;
                        OrderEvent event = OrderEvent.of(key, "BurstCustomer-" + i, "BurstProduct", i, 10.0);
                        kafkaTemplate.send(backpressureTopic, key, event);
                }

                eventLogService.success("backpressure", "Producer",
                                String.format("✅ Burst complete: %d messages sent", count));
        }

        // ==================== SCENARIO 10: Schema Evolution ====================

        /**
         * Gửi message V1 (OrderEvent) rồi V2 (OrderEventV2).
         * Consumer đang expect V1 schema → V2 message có fields mới → xử lý lỗi.
         */
        public void sendSchemaEvolutionMessages() {
                // V1 message
                OrderEvent v1 = OrderEvent.of("schema-v1", "V1Customer", "V1Product", 1, 100.0);
                kafkaTemplate.send(schemaEvolutionTopic, "v1", v1);
                eventLogService.info("schema-evolution", "Producer", "📤 Sent V1 schema message (OrderEvent)");

                // V2 message (new fields)
                OrderEventV2 v2 = OrderEventV2.of("schema-v2", "V2Customer", "V2Product", 2, 200.0, "USD",
                                "123 Main St");
                kafkaTemplate.send(schemaEvolutionTopic, "v2", v2);
                eventLogService.warn("schema-evolution", "Producer",
                                "📤 Sent V2 schema message (OrderEventV2) - has new fields: currency, shippingAddress");
        }
}
