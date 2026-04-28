package me.khanhtq.demokafka.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import me.khanhtq.demokafka.dto.OrderEvent;
import me.khanhtq.demokafka.service.EventLogService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * SCENARIO 10: Schema Evolution
 * 
 * SCHEMA EVOLUTION STRATEGIES:
 * ┌──────────────────────────────────────────────────────────────────┐
 * │ 1. BACKWARD COMPATIBLE (V2 consumer reads V1 data) │
 * │ - Thêm field MỚI có DEFAULT VALUE → V1 data vẫn parse OK │
 * │ - Xóa field CŨ → V2 consumer bỏ qua field đó │
 * │ ✅ AN TOÀN: Deploy consumer mới trước, producer mới sau │
 * │ │
 * │ 2. FORWARD COMPATIBLE (V1 consumer reads V2 data) │
 * │ - V1 consumer sẽ IGNORE fields mới từ V2 │
 * │ - Miễn là V2 không XÓA fields mà V1 cần │
 * │ ✅ AN TOÀN: Deploy producer mới trước, consumer mới sau │
 * │ │
 * │ 3. BREAKING CHANGE (INCOMPATIBLE) │
 * │ - Đổi type của field (String → Integer) │
 * │ - Xóa required field │
 * │ - Đổi tên field │
 * │ ❌ NGUY HIỂM: Consumer crash, data loss │
 * │ │
 * │ BEST PRACTICE: │
 * │ - Dùng Schema Registry (Avro/Protobuf) cho production │
 * │ - Luôn test backward + forward compatibility trước deploy │
 * │ - Version topics (v1.orders, v2.orders) cho breaking changes │
 * └──────────────────────────────────────────────────────────────────┘
 */
@Component
public class SchemaEvolutionConsumer {

    private static final Logger log = LoggerFactory.getLogger(SchemaEvolutionConsumer.class);
    private final EventLogService eventLogService;
    private final ObjectMapper objectMapper;

    public SchemaEvolutionConsumer(EventLogService eventLogService, ObjectMapper objectMapper) {
        this.eventLogService = eventLogService;
        this.objectMapper = objectMapper;
    }

    /**
     * Consumer expecting V1 schema (OrderEvent).
     * 
     * Khi nhận V2 message (OrderEventV2):
     * - Jackson mặc định IGNORE unknown properties → V2 data sẽ mất fields mới
     * - Nếu DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES = true → Exception
     * 
     * Demo cả 2 trường hợp: V1 message OK, V2 message có thể có vấn đề.
     */
    @KafkaListener(topics = "${app.kafka.topics.schema-evolution}", groupId = "schema-v1-group")
    public void consumeAsV1(ConsumerRecord<String, Object> record) {
        try {
            Object rawValue = record.value();

            if (rawValue instanceof OrderEvent event) {
                eventLogService.success("schema-evolution", "V1-Consumer",
                        String.format("✅ V1 message parsed OK: id=%s, product=%s", event.id(), event.product()));
            } else {
                // V2 message arrives → Jackson có thể parse thành Map/LinkedHashMap
                // vì type header chỉ đến OrderEventV2 nhưng consumer expect OrderEvent
                String jsonStr = objectMapper.writeValueAsString(rawValue);
                JsonNode node = objectMapper.readTree(jsonStr);

                eventLogService.warn("schema-evolution", "V1-Consumer",
                        String.format("⚠️ Unknown schema received! Fields: %s | " +
                                "Extra fields consumer doesn't know: currency=%s, shippingAddress=%s",
                                node.fieldNames().toString(),
                                node.has("currency") ? node.get("currency").asText() : "N/A",
                                node.has("shippingAddress") ? node.get("shippingAddress").asText() : "N/A"));

                // Graceful handling: Extract known fields
                String id = node.has("id") ? node.get("id").asText() : "unknown";
                String product = node.has("product") ? node.get("product").asText() : "unknown";
                eventLogService.info("schema-evolution", "V1-Consumer",
                        String.format(
                                "🔄 Graceful degradation: Processing known fields: id=%s, product=%s (ignoring new fields)",
                                id, product));
            }
        } catch (Exception e) {
            eventLogService.error("schema-evolution", "V1-Consumer",
                    String.format("❌ Schema incompatibility error: %s", e.getMessage()));
        }
    }
}
