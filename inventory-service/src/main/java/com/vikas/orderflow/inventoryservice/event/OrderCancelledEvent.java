package com.vikas.orderflow.inventoryservice.event;

import java.util.UUID;

public record OrderCancelledEvent(
        UUID cancellationId,
        UUID orderId,
        String customerId,
        String productId,
        Integer quantity,
        String reason
) {}