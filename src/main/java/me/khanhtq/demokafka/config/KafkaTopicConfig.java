package me.khanhtq.demokafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Tạo sẵn các Kafka topics khi application khởi động.
 * 
 * LƯU Ý:
 * - auto.create.topics.enable=false trong docker-compose
 * → Buộc phải khai báo topic trước khi dùng (best practice cho production)
 * - Dùng TopicBuilder cho syntax gọn gàng
 * - partitions(3) để demo consumer group rebalancing
 */
@Configuration
public class KafkaTopicConfig {

    @Value("${app.kafka.topics.basic}")
    private String basicTopic;

    @Value("${app.kafka.topics.consumer-group}")
    private String consumerGroupTopic;

    @Value("${app.kafka.topics.retry-dlt}")
    private String retryDltTopic;

    @Value("${app.kafka.topics.delivery}")
    private String deliveryTopic;

    @Value("${app.kafka.topics.poison-pill}")
    private String poisonPillTopic;

    @Value("${app.kafka.topics.idempotent}")
    private String idempotentTopic;

    @Value("${app.kafka.topics.ordering}")
    private String orderingTopic;

    @Value("${app.kafka.topics.backpressure}")
    private String backpressureTopic;

    @Value("${app.kafka.topics.schema-evolution}")
    private String schemaEvolutionTopic;

    @Value("${app.kafka.topics.transactional}")
    private String transactionalTopic;

    @Bean
    public NewTopic basicTopic() {
        return TopicBuilder.name(basicTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic consumerGroupTopic() {
        return TopicBuilder.name(consumerGroupTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic retryDltTopic() {
        return TopicBuilder.name(retryDltTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    // DLT topic cho retry scenario - Spring Kafka tự tạo với suffix .DLT
    @Bean
    public NewTopic retryDltDeadLetterTopic() {
        return TopicBuilder.name(retryDltTopic + ".DLT")
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic deliveryTopic() {
        return TopicBuilder.name(deliveryTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic poisonPillTopic() {
        return TopicBuilder.name(poisonPillTopic)
                .partitions(1) // 1 partition để dễ observe
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic idempotentTopic() {
        return TopicBuilder.name(idempotentTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic orderingTopic() {
        return TopicBuilder.name(orderingTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic backpressureTopic() {
        return TopicBuilder.name(backpressureTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic schemaEvolutionTopic() {
        return TopicBuilder.name(schemaEvolutionTopic)
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic transactionalTopic() {
        return TopicBuilder.name(transactionalTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
