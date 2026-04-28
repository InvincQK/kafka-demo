package me.khanhtq.demokafka.consumer;

import me.khanhtq.demokafka.dto.OrderEvent;
import me.khanhtq.demokafka.service.EventLogService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * SCENARIO 2: Consumer Group Demo
 * 
 * KEY CONCEPTS:
 * - Cùng groupId → các consumer CHIA NHAU partitions.
 * Ví dụ: 3 partitions, 3 consumers → mỗi consumer 1 partition.
 * - Nếu 1 consumer chết → Kafka REBALANCE → partition được assign cho consumer
 * khác.
 * - Consumer NHIỀU HƠN partitions → consumer thừa sẽ IDLE.
 * 
 * TRONG DEMO NÀY:
 * - Chỉ có 1 JVM → 1 consumer instance thật sự
 * - concurrency trong container factory quyết định số threads
 * - Mỗi thread hoạt động như 1 consumer riêng biệt trong group
 */
@Component
public class ConsumerGroupDemo {

    private static final Logger log = LoggerFactory.getLogger(ConsumerGroupDemo.class);
    private final EventLogService eventLogService;

    public ConsumerGroupDemo(EventLogService eventLogService) {
        this.eventLogService = eventLogService;
    }

    /**
     * Consumer A trong group.
     * Lưu ý: Trong thực tế, đây là CÙNG code chạy trên nhiều JVM khác nhau.
     * Ở đây dùng listener khác nhau để simulate.
     */
    @KafkaListener(topics = "${app.kafka.topics.consumer-group}", groupId = "demo-consumer-group", properties = {
            "max.poll.records=5" })
    public void consumeAsGroupMember(ConsumerRecord<String, OrderEvent> record) {
        OrderEvent event = record.value();
        String threadName = Thread.currentThread().getName();

        eventLogService.info("consumer-group", "Consumer[" + threadName + "]",
                String.format("📥 key=%s | partition=%d | offset=%d | customer=%s",
                        record.key(), record.partition()    , record.offset(), event.customerName()));
    }
}
