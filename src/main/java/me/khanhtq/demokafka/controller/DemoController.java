package me.khanhtq.demokafka.controller;

import me.khanhtq.demokafka.producer.KafkaProducerService;
import me.khanhtq.demokafka.service.EventLogService;
import me.khanhtq.demokafka.service.IdempotencyService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.UUID;

/**
 * REST Controller để trigger các demo scenarios từ Frontend Dashboard.
 * Mỗi endpoint tương ứng 1 scenario.
 */
@RestController
@RequestMapping("/api/demo")
@CrossOrigin(origins = "*")
public class DemoController {

    private final KafkaProducerService producerService;
    private final EventLogService eventLogService;
    private final IdempotencyService idempotencyService;

    public DemoController(KafkaProducerService producerService,
            EventLogService eventLogService,
            IdempotencyService idempotencyService) {
        this.producerService = producerService;
        this.eventLogService = eventLogService;
        this.idempotencyService = idempotencyService;
    }

    // ==================== SCENARIO 1: Basic Produce/Consume ====================
    @PostMapping("/basic")
    public ResponseEntity<Map<String, String>> basicDemo(@RequestParam(defaultValue = "Hello Kafka!") String message) {
        producerService.sendBasicMessage(message);
        return ResponseEntity.ok(Map.of("status", "sent", "message", message));
    }

    // ==================== SCENARIO 2: Consumer Group ====================
    @PostMapping("/consumer-group")
    public ResponseEntity<Map<String, String>> consumerGroupDemo(
            @RequestParam(defaultValue = "10") int count) {
        producerService.sendConsumerGroupMessages(count);
        return ResponseEntity.ok(Map.of("status", "sent", "count", String.valueOf(count)));
    }

    // ==================== SCENARIO 3: Deserialization Error ====================
    @PostMapping("/deserialization-error")
    public ResponseEntity<Map<String, String>> deserializationDemo() {
        producerService.sendPoisonData();
        return ResponseEntity.ok(Map.of("status", "sent", "description",
                "Sent valid + invalid messages. Check logs for ErrorHandlingDeserializer behavior."));
    }

    // ==================== SCENARIO 4: Retry + DLT ====================
    @PostMapping("/retry-dlt")
    public ResponseEntity<Map<String, String>> retryDltDemo(
            @RequestParam(defaultValue = "true") boolean willFail) {
        producerService.sendRetryMessage(willFail);
        return ResponseEntity.ok(Map.of("status", "sent", "willFail", String.valueOf(willFail)));
    }

    // ==================== SCENARIO 5: Delivery Semantics ====================
    @PostMapping("/delivery/at-least-once")
    public ResponseEntity<Map<String, String>> deliveryAtLeastOnce() {
        String key = UUID.randomUUID().toString().substring(0, 8);
        var event = me.khanhtq.demokafka.dto.OrderEvent.of(key, "DeliveryCustomer", "DeliveryProduct", 1, 100.0);
        // Gửi message tới delivery topic (at-least-once)
        producerService.sendBasicDeliveryMessage(event);
        return ResponseEntity.ok(Map.of("status", "sent", "mode", "at-least-once"));
    }

    @PostMapping("/delivery/transactional")
    public ResponseEntity<Map<String, String>> deliveryTransactional(
            @RequestParam(defaultValue = "3") int count) {
        producerService.sendTransactional(count);
        return ResponseEntity.ok(Map.of("status", "sent", "mode", "exactly-once",
                "count", String.valueOf(count)));
    }

    // ==================== SCENARIO 6: Poison Pill ====================
    @PostMapping("/poison-pill")
    public ResponseEntity<Map<String, String>> poisonPillDemo() {
        producerService.sendPoisonPillMessages();
        return ResponseEntity.ok(Map.of("status", "sent", "description",
                "Sent normal + poison + normal messages. Watch how consumer handles the poison pill."));
    }

    // ==================== SCENARIO 7: Idempotency ====================
    @PostMapping("/idempotent")
    public ResponseEntity<Map<String, String>> idempotentDemo(
            @RequestParam(defaultValue = "5") int duplicateCount) {
        producerService.sendDuplicateMessages(duplicateCount);
        return ResponseEntity.ok(Map.of("status", "sent", "duplicateCount", String.valueOf(duplicateCount)));
    }

    @PostMapping("/idempotent/reset")
    public ResponseEntity<Map<String, String>> resetIdempotency() {
        idempotencyService.reset();
        eventLogService.info("idempotent", "System", "🔄 Idempotency store cleared");
        return ResponseEntity.ok(Map.of("status", "cleared"));
    }

    // ==================== SCENARIO 8: Message Ordering ====================
    @PostMapping("/ordering")
    public ResponseEntity<Map<String, String>> orderingDemo(
            @RequestParam(defaultValue = "5") int steps) {
        String orderId = "ORDER-" + UUID.randomUUID().toString().substring(0, 6);
        producerService.sendOrderedMessages(orderId, steps);
        return ResponseEntity.ok(Map.of("status", "sent", "orderId", orderId, "steps", String.valueOf(steps)));
    }

    // ==================== SCENARIO 9: Backpressure ====================
    @PostMapping("/backpressure")
    public ResponseEntity<Map<String, String>> backpressureDemo(
            @RequestParam(defaultValue = "50") int count) {
        producerService.sendBurstMessages(count);
        return ResponseEntity.ok(Map.of("status", "sent", "burstCount", String.valueOf(count),
                "description", "Consumer processes at ~2 msg/s. Watch the lag grow!"));
    }

    // ==================== SCENARIO 10: Schema Evolution ====================
    @PostMapping("/schema-evolution")
    public ResponseEntity<Map<String, String>> schemaEvolutionDemo() {
        producerService.sendSchemaEvolutionMessages();
        return ResponseEntity.ok(Map.of("status", "sent", "description",
                "Sent V1 + V2 messages. V1 consumer will handle/degrade gracefully."));
    }
}
