package me.khanhtq.demokafka.consumer;

import me.khanhtq.demokafka.dto.OrderEvent;
import me.khanhtq.demokafka.service.EventLogService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * SCENARIO 4: Retry + Dead Letter Topic (DLT)
 * 
 * FLOW KHI XẢY RA LỖI:
 * ┌──────────────────────────────────────────────────────┐
 * │ Message arrives │
 * │ ↓ │
 * │ Consumer processes → EXCEPTION thrown │
 * │ ↓ │
 * │ DefaultErrorHandler catches exception │
 * │ ↓ │
 * │ Retry 1 (after 1s) → Still fails │
 * │ Retry 2 (after 1s) → Still fails │
 * │ Retry 3 (after 1s) → Still fails │
 * │ ↓ │
 * │ DeadLetterPublishingRecoverer │
 * │ → Gửi message vào topic: demo.retry-dlt.DLT │
 * │ → Consumer tiếp tục xử lý message tiếp theo │
 * └──────────────────────────────────────────────────────┘
 * 
 * containerFactory = "retryDltContainerFactory":
 * - Được config trong KafkaConfig.java
 * - Đã setup DefaultErrorHandler + DeadLetterPublishingRecoverer
 */
@Component
public class RetryDltConsumer {

    private static final Logger log = LoggerFactory.getLogger(RetryDltConsumer.class);
    private final EventLogService eventLogService;

    public RetryDltConsumer(EventLogService eventLogService) {
        this.eventLogService = eventLogService;
    }

    @KafkaListener(topics = "${app.kafka.topics.retry-dlt}", groupId = "retry-dlt-group", containerFactory = "retryDltContainerFactory")
    public void consume(ConsumerRecord<String, OrderEvent> record) {
        OrderEvent event = record.value();

        // Nếu status = "FORCE_ERROR" → simulate business logic error
        if ("FORCE_ERROR".equals(event.status())) {
            eventLogService.error("retry-dlt", "Consumer",
                    String.format("❌ Processing failed for id=%s (will be retried by ErrorHandler)", event.id()));
            throw new RuntimeException("Simulated business error for order: " + event.id());
        }

        eventLogService.success("retry-dlt", "Consumer",
                String.format("✅ Successfully processed: id=%s, product=%s", event.id(), event.product()));
    }

    /**
     * Consumer cho Dead Letter Topic.
     * Messages đến đây là những messages đã retry hết số lần mà vẫn fail.
     * 
     * TRONG THỰC TẾ:
     * - Log vào monitoring system (Grafana, ELK)
     * - Gửi alert cho dev team
     * - Lưu vào DB để xem xét sau
     * - Có thể retry thủ công sau khi fix bug
     */
    @KafkaListener(topics = "${app.kafka.topics.retry-dlt}.DLT", groupId = "retry-dlt-dead-group")
    public void consumeDeadLetter(ConsumerRecord<String, OrderEvent> record) {
        OrderEvent event = record.value();

        eventLogService.error("retry-dlt", "DLT-Consumer",
                String.format("☠️ DEAD LETTER received: id=%s | Original error exhausted all retries. " +
                        "In production: log to monitoring, alert team, save to DB for manual review.",
                        event.id()));
    }
}
