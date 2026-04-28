package me.khanhtq.demokafka.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
import java.time.LocalDateTime;

/**
 * DTO chính dùng cho hầu hết các scenario.
 * Record giúp code gọn gàng, immutable by default.
 */
public record OrderEvent(
        String id,
        String customerName,
        String product,
        int quantity,
        double price,
        String status,
        @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss") LocalDateTime createdAt) {
    public static OrderEvent of(String id, String customerName, String product, int quantity, double price) {
        return new OrderEvent(id, customerName, product, quantity, price, "CREATED", LocalDateTime.now());
    }

    public OrderEvent withStatus(String newStatus) {
        return new OrderEvent(id, customerName, product, quantity, price, newStatus, createdAt);
    }
}
