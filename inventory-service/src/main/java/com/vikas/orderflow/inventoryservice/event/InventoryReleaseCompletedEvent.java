package com.vikas.orderflow.inventoryservice.event;

import java.util.UUID;

public record InventoryReleaseCompletedEvent(
        UUID paymentId,
        UUID orderId,
        String productId,
        Integer quantity
) {}