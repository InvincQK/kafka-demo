package me.khanhtq.demokafka.config;

import me.khanhtq.demokafka.service.EventLogService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka configuration trung tâm.
 * <p>
 * CÁC ĐIỂM QUAN TRỌNG:
 * <p>
 * 1. DefaultErrorHandler: Cơ chế retry tự động của Spring Kafka
 * - Khi consumer throw exception → retry N lần
 * - Sau N lần fail → gửi message vào Dead Letter Topic (DLT)
 * <p>
 * 2. DeadLetterPublishingRecoverer: Tự động gửi failed message vào topic .DLT
 * - Message gốc được giữ nguyên
 * - Headers chứa thông tin lỗi (exception, stack trace, topic gốc)
 * <p>
 * 3. Transactional ProducerFactory: Cho exactly-once semantics
 * - Kết hợp với consumer isolation.level=read_committed
 */
@Configuration
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;
    @Autowired
    private KafkaProperties kafkaProperties;

    // ==================== PRODUCER CONFIG ====================
    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        // buildProducerProperties() sẽ tự động lấy các thông số
        // như bootstrap-servers, acks, idempotence... từ YAML của bạn.
        return new DefaultKafkaProducerFactory<>(kafkaProperties.buildProducerProperties());
    }

    /**
     * KafkaTemplate bình thường: Dùng cho các task send() thông thường,
     * không cần @Transactional.
     */
    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    /**
     * ProducerFactory cho transactional scenarios (exactly-once).
     * TransactionIdPrefix giúp Kafka phân biệt các transaction producer.
     */
    @Bean
    public ProducerFactory<String, Object> transactionalProducerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "demo-tx-");
        DefaultKafkaProducerFactory<String, Object> factory = new DefaultKafkaProducerFactory<>(props);
        factory.setTransactionIdPrefix("demo-tx-");
        return factory;
    }

    @Bean("transactionalKafkaTemplate")
    public KafkaTemplate<String, Object> transactionalKafkaTemplate() {
        return new KafkaTemplate<>(transactionalProducerFactory());
    }

    // ==================== CONSUMER CONFIG ====================

    /**
     * Consumer factory với retry + DLT error handling.
     * <p>
     * Flow khi consumer xử lý fail:
     * 1. Exception thrown → DefaultErrorHandler catch
     * 2. Retry 3 lần, mỗi lần cách nhau 1 giây
     * 3. Sau 3 lần fail → DeadLetterPublishingRecoverer gửi vào .DLT topic
     * 4. Consumer tiếp tục xử lý message tiếp theo (không bị block)
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> retryDltContainerFactory(
            ConsumerFactory<String, Object> consumerFactory,
            KafkaTemplate<String, Object> kafkaTemplate,
            EventLogService eventLogService) {

        ConcurrentKafkaListenerContainerFactory<String, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        // "Sau mỗi khi hàm @KafkaListener xử lý xong một bản ghi thành công, hãy commit offset của bản ghi đó ngay lập tức"
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);

        // DeadLetterPublishingRecoverer: Sau khi retry hết sẽ gửi message vào .DLT
        // topic
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate);

        // DefaultErrorHandler: Retry 3 lần, mỗi lần 1 giây, sau đó gọi recoverer
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 3));

        // Log mỗi lần retry
        errorHandler.setRetryListeners((record, ex, deliveryAttempt) -> {
            eventLogService.warn("retry-dlt", "ErrorHandler",
                    String.format("Retry attempt %d for message: %s | Error: %s",
                            deliveryAttempt, ((ConsumerRecord<?, ?>) record).value(), ex.getMessage()));
        });

        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }

    /**
     * Container factory cho manual commit scenarios.
     * Dùng MANUAL ack mode: consumer phải tự gọi acknowledgment.acknowledge()
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> manualAckContainerFactory(
            ConsumerFactory<String, Object> consumerFactory) {

        ConcurrentKafkaListenerContainerFactory<String, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        return factory;
    }

    /**
     * Container factory cho backpressure demo.
     * idle-between-polls giúp kiểm soát tốc độ consume.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> backpressureContainerFactory(
            ConsumerFactory<String, Object> consumerFactory) {

        ConcurrentKafkaListenerContainerFactory<String, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        factory.getContainerProperties().setIdleBetweenPolls(2000L); // Slow down polling
        factory.setConcurrency(1); // Single thread consumer
        return factory;
    }
}
