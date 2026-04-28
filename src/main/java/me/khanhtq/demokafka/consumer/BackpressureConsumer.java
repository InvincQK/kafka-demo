package me.khanhtq.demokafka.consumer;

import me.khanhtq.demokafka.dto.OrderEvent;
import me.khanhtq.demokafka.service.EventLogService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

/**
 * SCENARIO 9: Consumer Lag & Backpressure
 * 
 * CONSUMER LAG = Số message chưa được xử lý.
 * Lag = Latest Offset - Consumer Committed Offset
 * 
 * KHI NÀO XẢY RA LAG?
 * - Producer gửi nhanh hơn consumer xử lý
 * - Consumer đang xử lý tác vụ nặng (DB write, API call)
 * - Consumer bị restart, rebalance takes time
 * 
 * GIẢI PHÁP:
 * 1. Tăng consumer instances / partitions (scale out)
 * 2. Tối ưu processing time
 * 3. Batch processing (pollRecords thay vì 1 record)
 * 4. Backpressure: Pause/Resume consumer container
 * 5. Rate limiting ở producer side
 * 
 * DEMO: Consumer sleep 500ms mỗi message → chậm hơn producer burst.
 */
@Component
public class BackpressureConsumer {

    private static final Logger log = LoggerFactory.getLogger(BackpressureConsumer.class);
    private final EventLogService eventLogService;
    private final AtomicLong processedCount = new AtomicLong(0);
    private final AtomicLong startTime = new AtomicLong(0);

    public BackpressureConsumer(EventLogService eventLogService) {
        this.eventLogService = eventLogService;
    }

    @KafkaListener(topics = "${app.kafka.topics.backpressure}", groupId = "backpressure-group", containerFactory = "backpressureContainerFactory")
    public void consume(ConsumerRecord<String, OrderEvent> record) throws InterruptedException {
        long count = processedCount.incrementAndGet();
        if (count == 1) {
            startTime.set(System.currentTimeMillis());
        }

        OrderEvent event = record.value();

        // Simulate SLOW processing
        Thread.sleep(500);

        long elapsed = System.currentTimeMillis() - startTime.get();
        double throughput = count * 1000.0 / Math.max(elapsed, 1);

        eventLogService.info("backpressure", "SlowConsumer",
                String.format("🐌 Processed #%d: key=%s | partition=%d | offset=%d | throughput=%.1f msg/s",
                        count, record.key(), record.partition(), record.offset(), throughput));

        if (count % 10 == 0) {
            eventLogService.warn("backpressure", "SlowConsumer",
                    String.format("📊 Stats: %d messages processed in %dms | Avg throughput: %.1f msg/s. " +
                            "In production: consider scaling consumers or optimizing processing.",
                            count, elapsed, throughput));
        }
    }

    public void resetStats() {
        processedCount.set(0);
        startTime.set(0);
    }
}
