package me.khanhtq.demokafka.consumer;

import me.khanhtq.demokafka.dto.OrderEvent;
import me.khanhtq.demokafka.service.EventLogService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * SCENARIO 8: Message Ordering
 * 
 * KAFKA ORDERING RULES:
 * ┌──────────────────────────────────────────────────────────────┐
 * │ ✅ CÙNG Partition = ĐÚNG thứ tự (GUARANTEED) │
 * │ Messages trong 1 partition luôn được consume theo thứ tự │
 * │ → Dùng CÙNG partition key để đảm bảo ordering │
 * │ │
 * │ ❌ KHÁC Partition = KHÔNG đảm bảo thứ tự │
 * │ Messages ở partitions khác nhau có thể đến bất kỳ lúc nào│
 * │ │
 * │ ⚠️ RETRY có thể PHÁ thứ tự! │
 * │ Message A fail, retry → Message B processed trước A │
 * │ → Giải pháp: max.in.flight.requests.per.connection = 1 │
 * │ (nhưng giảm throughput) │
 * └──────────────────────────────────────────────────────────────┘
 * 
 * DEMO: Gửi messages với cùng key (orderId) → cùng partition → đúng thứ tự.
 * Consumer verify bằng cách track sequence number.
 */
@Component
public class OrderingConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderingConsumer.class);
    private final EventLogService eventLogService;

    // Track last processed step per orderId
    private final ConcurrentHashMap<String, AtomicInteger> lastStepMap = new ConcurrentHashMap<>();

    public OrderingConsumer(EventLogService eventLogService) {
        this.eventLogService = eventLogService;
    }

    @KafkaListener(topics = "${app.kafka.topics.ordering}", groupId = "ordering-group", concurrency = "1" // Single
                                                                                                          // thread để
                                                                                                          // verify
                                                                                                          // ordering
    )
    public void consume(ConsumerRecord<String, OrderEvent> record) {
        OrderEvent event = record.value();
        int currentStep = event.quantity(); // Dùng quantity field làm step number

        // Track ordering
        AtomicInteger lastStep = lastStepMap.computeIfAbsent(event.id(), k -> new AtomicInteger(0));
        int previousStep = lastStep.getAndSet(currentStep);

        boolean inOrder = previousStep < currentStep;
        String orderStatus = inOrder ? "✅ IN ORDER" : "❌ OUT OF ORDER";

        eventLogService.info("ordering", "Consumer",
                String.format("%s | orderId=%s | step %d [%s] → partition=%d, offset=%d | prev_step=%d",
                        orderStatus, event.id(), currentStep, event.status(),
                        record.partition(), record.offset(), previousStep));

        if (!inOrder) {
            eventLogService.error("ordering", "Consumer",
                    String.format("⚠️ ORDER VIOLATION: Expected step > %d but got %d for orderId=%s",
                            previousStep, currentStep, event.id()));
        }
    }

    /**
     * Reset tracking state (cho demo purpose).
     */
    public void reset() {
        lastStepMap.clear();
    }
}
