package me.khanhtq.demokafka.consumer;

import me.khanhtq.demokafka.dto.OrderEvent;
import me.khanhtq.demokafka.service.EventLogService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * SCENARIO 5: Delivery Semantics (At-most-once, At-least-once, Exactly-once)
 * 
 * ┌─────────────────────────────────────────────────────────────────────┐
 * │ AT-MOST-ONCE (Commit TRƯỚC khi xử lý) │
 * │ - Offset được commit ngay khi nhận message │
 * │ - Nếu xử lý fail → message MẤT (không retry) │
 * │ - Dùng khi: Acceptable to lose some messages (metrics, logging) │
 * │ │
 * │ AT-LEAST-ONCE (Commit SAU khi xử lý) ← PHỔBBIẾN NHẤT │
 * │ - Xử lý xong → commit offset │
 * │ - Nếu crash trước khi commit → message được deliver LẠI │
 * │ - Có thể gây DUPLICATE → cần idempotent consumer │
 * │ - Dùng khi: Cannot lose messages (orders, payments) │
 * │ │
 * │ EXACTLY-ONCE (Transactions) │
 * │ - Producer + Consumer trong cùng transaction │
 * │ - Consumer dùng isolation.level=read_committed │
 * │ - Offset commit cùng transaction với business logic │
 * │ - Performance overhead cao nhất │
 * │ - Dùng khi: Financial transactions, critical data │
 * └─────────────────────────────────────────────────────────────────────┘
 */
@Component
public class DeliverySemanticConsumer {

    private static final Logger log = LoggerFactory.getLogger(DeliverySemanticConsumer.class);
    private final EventLogService eventLogService;

    public DeliverySemanticConsumer(EventLogService eventLogService) {
        this.eventLogService = eventLogService;
    }

    /**
     * At-least-once: AckMode.RECORD → auto commit sau mỗi record.
     * Nếu consumer crash SAU xử lý nhưng TRƯỚC commit → message deliver lại.
     */
    @KafkaListener(topics = "${app.kafka.topics.delivery}", groupId = "delivery-at-least-once-group")
    public void consumeAtLeastOnce(ConsumerRecord<String, OrderEvent> record) {
        OrderEvent event = record.value();

        // Simulate processing
        eventLogService.info("delivery", "AtLeastOnce-Consumer",
                String.format("📥 Processing: id=%s | partition=%d | offset=%d",
                        event.id(), record.partition(), record.offset()));

        // Offset được commit TỰ ĐỘNG sau khi method return (AckMode.RECORD)
        // Nếu throw exception ở đây → offset KHÔNG commit → message sẽ deliver lại
        eventLogService.success("delivery", "AtLeastOnce-Consumer",
                String.format("✅ Done. Offset will be committed automatically."));
    }

    /**
     * Manual acknowledgment: Consumer tự quyết định khi nào commit offset.
     * → Kiểm soát tốt hơn, nhưng code phức tạp hơn.
     */
    @KafkaListener(topics = "${app.kafka.topics.delivery}", groupId = "delivery-manual-group", containerFactory = "manualAckContainerFactory")
    public void consumeManualAck(ConsumerRecord<String, OrderEvent> record, Acknowledgment acknowledgment) {
        OrderEvent event = record.value();

        eventLogService.info("delivery", "ManualAck-Consumer",
                String.format("📥 Processing: id=%s (manual ack mode)", event.id()));

        try {
            // Business logic ở đây...
            Thread.sleep(100); // Simulate work

            // CHỈ commit offset khi business logic THÀNH CÔNG
            acknowledgment.acknowledge();
            eventLogService.success("delivery", "ManualAck-Consumer",
                    String.format("✅ Acknowledged: id=%s | Offset committed manually", event.id()));
        } catch (Exception e) {
            // KHÔNG acknowledge → offset KHÔNG commit → message sẽ deliver lại
            eventLogService.error("delivery", "ManualAck-Consumer",
                    String.format("❌ Failed, NOT acknowledging: id=%s | Message will be redelivered", event.id()));
        }
    }

    /**
     * Transactional consumer - xử lý messages từ transactional producer.
     */
    @KafkaListener(topics = "${app.kafka.topics.transactional}", groupId = "delivery-transactional-group", properties = {
            "isolation.level=read_committed" })
    public void consumeTransactional(ConsumerRecord<String, OrderEvent> record) {
        OrderEvent event = record.value();

        eventLogService.info("delivery", "Transactional-Consumer",
                String.format("📥 [EXACTLY-ONCE] Received committed message: id=%s | partition=%d | offset=%d",
                        event.id(), record.partition(), record.offset()));
    }
}
