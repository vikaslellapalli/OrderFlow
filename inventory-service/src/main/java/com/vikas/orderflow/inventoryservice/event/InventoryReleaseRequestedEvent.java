package com.vikas.orderflow.inventoryservice.event;

import java.util.UUID;

public record InventoryReleaseRequestedEvent(
        UUID paymentId,
        UUID orderId,
        String productId,
        Integer quantity,
        String reason
) {
}