package me.khanhtq.demokafka.consumer;

import me.khanhtq.demokafka.dto.OrderEvent;
import me.khanhtq.demokafka.service.EventLogService;
import me.khanhtq.demokafka.service.IdempotencyService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * SCENARIO 7: Idempotent Consumer (Xử lý Duplicate)
 * 
 * TẠI SAO CẦN IDEMPOTENCY?
 * - At-least-once delivery → consumer có thể nhận CÙNG message NHIỀU lần
 * - Network partition, consumer crash, rebalance → duplicate delivery
 * - Kafka KHÔNG đảm bảo exactly-once ở consumer level (trừ khi dùng
 * Transactions)
 * 
 * PATTERN:
 * ┌────────────────────────────────────────────┐
 * │ 1. Nhận message │
 * │ 2. Kiểm tra messageId đã xử lý chưa? │
 * │ ├── ĐÃ XỬ LÝ → SKIP (return) │
 * │ └── CHƯA → Xử lý + Lưu messageId │
 * │ 3. Commit offset │
 * └────────────────────────────────────────────┘
 * 
 * CÁCH LƯU PROCESSED IDs (production):
 * - Redis SET/SETNX: Nhanh, có TTL
 * - Database UNIQUE constraint: An toàn, persistent
 * - Bloom filter: Tiết kiệm memory, nhưng có false positive
 */
@Component
public class IdempotentConsumer {

    private static final Logger log = LoggerFactory.getLogger(IdempotentConsumer.class);
    private final EventLogService eventLogService;
    private final IdempotencyService idempotencyService;

    public IdempotentConsumer(EventLogService eventLogService, IdempotencyService idempotencyService) {
        this.eventLogService = eventLogService;
        this.idempotencyService = idempotencyService;
    }

    @KafkaListener(topics = "${app.kafka.topics.idempotent}", groupId = "idempotent-group")
    public void consume(ConsumerRecord<String, OrderEvent> record) {
        OrderEvent event = record.value();
        String messageId = event.id(); // Dùng business ID làm idempotency key

        // STEP 1: Kiểm tra duplicate
        if (!idempotencyService.tryProcess(messageId)) {
            eventLogService.warn("idempotent", "Consumer",
                    String.format("⚠️ DUPLICATE detected! id=%s | SKIPPING (already processed)", messageId));
            return; // Skip duplicate
        }

        // STEP 2: Xử lý business logic (chỉ chạy 1 lần duy nhất)
        eventLogService.success("idempotent", "Consumer",
                String.format("✅ FIRST TIME processing: id=%s | product=%s, qty=%d | Total processed: %d",
                        messageId, event.product(), event.quantity(), idempotencyService.getProcessedCount()));
    }
}
