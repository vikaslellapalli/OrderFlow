package com.vikas.orderflow.orderservice.event;

import java.util.UUID;

public record InventoryCancellationCompletedEvent(
        UUID cancellationId,
        UUID orderId,
        String productId,
        Integer quantity
) {}