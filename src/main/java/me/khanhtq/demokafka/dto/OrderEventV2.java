package me.khanhtq.demokafka.dto;

/**
 * DTO cho schema evolution demo.
 * Version 2 thêm field mới so với OrderEvent gốc.
 */
public record OrderEventV2(
        String id,
        String customerName,
        String product,
        int quantity,
        double price,
        String status,
        String currency, // NEW field in V2
        String shippingAddress // NEW field in V2
) {
    public static OrderEventV2 of(String id, String customerName, String product,
            int quantity, double price, String currency, String shippingAddress) {
        return new OrderEventV2(id, customerName, product, quantity, price, "CREATED", currency, shippingAddress);
    }
}
