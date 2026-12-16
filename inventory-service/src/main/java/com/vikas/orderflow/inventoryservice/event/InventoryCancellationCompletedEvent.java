package com.vikas.orderflow.inventoryservice.event;

import java.util.UUID;

public record InventoryCancellationCompletedEvent(
        UUID cancellationId,
        UUID orderId,
        String productId,
        Integer quantity
) {}