
package com.vikas.orderflow.orderservice.dto;

import com.vikas.orderflow.orderservice.enums.OrderStatus;

import java.math.BigDecimal;
import java.util.UUID;

public record OrderResponse(
        UUID orderId,
        String customerId,
        String productId,
        Integer quantity,
        BigDecimal totalAmount,
        OrderStatus status
) {
}
