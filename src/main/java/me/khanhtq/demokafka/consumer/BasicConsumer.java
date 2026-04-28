package me.khanhtq.demokafka.consumer;

import me.khanhtq.demokafka.dto.OrderEvent;
import me.khanhtq.demokafka.service.EventLogService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * SCENARIO 1: Basic Consumer
 * 
 * Đây là consumer đơn giản nhất - chỉ lắng nghe và xử lý message.
 * 
 * KEY CONCEPTS:
 * - @KafkaListener: Annotation biến method thành Kafka consumer
 * - topics: Topic(s) cần lắng nghe
 * - groupId: Consumer group ID - nhiều consumer cùng group sẽ chia nhau
 * partitions
 * - ConsumerRecord: Chứa toàn bộ metadata (key, value, partition, offset,
 * headers, timestamp)
 */
@Component
public class BasicConsumer {

    private static final Logger log = LoggerFactory.getLogger(BasicConsumer.class);
    private final EventLogService eventLogService;

    public BasicConsumer(EventLogService eventLogService) {
        this.eventLogService = eventLogService;
    }

    @KafkaListener(topics = "${app.kafka.topics.basic}", groupId = "basic-group")
    public void consume(ConsumerRecord<String, OrderEvent> record) {
        OrderEvent event = record.value();

        eventLogService.success("basic", "Consumer",
                String.format("📥 Received: key=%s | partition=%d | offset=%d | product=%s, qty=%d, price=%.2f",
                        record.key(), record.partition(), record.offset(),
                        event.product(), event.quantity(), event.price()));
    }
}
