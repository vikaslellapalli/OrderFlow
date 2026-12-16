package com.vikas.orderflow.orderservice.event;

import java.util.UUID;

public record InventoryReleaseCompletedEvent(
        UUID paymentId,
        UUID orderId,
        String productId,
        Integer quantity
) {}