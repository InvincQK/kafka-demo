package me.khanhtq.demokafka.consumer;

import me.khanhtq.demokafka.dto.OrderEvent;
import me.khanhtq.demokafka.service.EventLogService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * SCENARIO 6: Poison Pill Message
 * <p>
 * POISON PILL: Message khiến consumer crash liên tục, không thể xử lý.
 * <p>
 * KHÁC VỚI DESERIALIZATION ERROR:
 * - Deserialization error: Message không parse được (format sai)
 * → ErrorHandlingDeserializer tự xử lý, skip message, consumer tiếp tục
 * - Poison Pill: Message parse OK nhưng business logic LUÔN thất bại
 * → Nếu không có error handler → consumer bị stuck, retry vô hạn
 * <p>
 * GIẢI PHÁP:
 * 1. Dùng DefaultErrorHandler (retry N lần rồi gửi vào DLT) - SPRING KAFKA
 * 2. Tự validate + skip trong code - MANUAL
 * 3. Circuit breaker pattern - MANUAL
 * <p>
 * Demo này dùng cách 2: Tự validate và skip poison messages.
 * <p>
 * FLOW:
 * 1. Nhận message → check isPoisonPill()
 * 2. Nếu poison → LOG CẢNH BÁO → SKIP (không throw exception)
 * 3. Nếu valid → processOrder() → nếu lỗi business → bắt exception, log, skip
 * 4. Consumer LUÔN tiếp tục, không bao giờ bị stuck
 */
@Component
public class PoisonPillConsumer {

    private static final Logger log = LoggerFactory.getLogger(PoisonPillConsumer.class);
    private final EventLogService eventLogService;

    public PoisonPillConsumer(EventLogService eventLogService) {
        this.eventLogService = eventLogService;
    }

    @KafkaListener(topics = "${app.kafka.topics.poison-pill}", groupId = "poison-pill-group")
    public void consume(ConsumerRecord<String, OrderEvent> record) {
        OrderEvent event = record.value();

        eventLogService.info("poison-pill", "Consumer",
                String.format("📩 Received: key=%s, partition=%d, offset=%d | id=%s, product=%s, qty=%d, status=%s",
                        record.key(), record.partition(), record.offset(),
                        event.id(), event.product(), event.quantity(), event.status()));

        // ===== BƯỚC 1: KIỂM TRA POISON PILL =====
        // Validate message TRƯỚC khi xử lý business logic
        // Nếu là poison → skip ngay, KHÔNG để exception lan ra
        if (isPoisonPill(event)) {
            eventLogService.warn("poison-pill", "Consumer",
                    String.format("☠️ POISON PILL DETECTED → SKIPPED! id=%s | Reason: product=%s, qty=%d, status=%s",
                            event.id(), event.product(), event.quantity(), event.status()));
            log.warn("Poison pill detected and skipped: {}", event);
            // KHÔNG throw exception → consumer tiếp tục xử lý message tiếp theo
            // Offset vẫn được commit → message không bị retry
            return;
        }

        // ===== BƯỚC 2: XỬ LÝ BUSINESS LOGIC =====
        // Wrap trong try-catch để tránh exception không mong muốn làm stuck consumer
        try {
            processOrder(event);
            eventLogService.success("poison-pill", "Consumer",
                    String.format("✅ Processed successfully: id=%s, product=%s", event.id(), event.product()));
        } catch (Exception ex) {
            // Business logic thất bại → log và skip, KHÔNG retry
            eventLogService.error("poison-pill", "Consumer",
                    String.format("❌ Business error (skipped): id=%s | Error: %s", event.id(), ex.getMessage()));
            log.error("Business processing failed for event: {}", event, ex);
        }
    }

    /**
     * Validate message trước khi xử lý.
     * Rules có thể phức tạp tùy business, ở đây đơn giản check invalid data.
     * <p>
     * Trong production, có thể kết hợp:
     * - Schema validation
     * - Business rule validation
     * - Rate limiting / circuit breaker
     */
    private boolean isPoisonPill(OrderEvent event) {
        if (event.quantity() < 0)
            return true;
        if (event.price() < 0)
            return true;
        if ("POISON".equals(event.status()))
            return true;
        if ("POISON_PRODUCT".equals(event.product()))
            return true;
        return false;
    }

    private void processOrder(OrderEvent event) {
        // Simulate business logic
        if (event.quantity() == 0) {
            throw new IllegalArgumentException("Quantity cannot be 0");
        }
        // ... more business logic
    }
}
