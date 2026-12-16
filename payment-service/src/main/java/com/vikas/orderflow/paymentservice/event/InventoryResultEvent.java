package com.vikas.orderflow.paymentservice.event;

import java.math.BigDecimal;
import java.util.UUID;

public record InventoryResultEvent(
    UUID orderId,
    String customerId,
    String productId,
    Integer quantity,
    BigDecimal totalAmount,
    String status,
    String reason
) {}
