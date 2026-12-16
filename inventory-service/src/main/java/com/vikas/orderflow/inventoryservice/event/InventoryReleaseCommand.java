package com.vikas.orderflow.inventoryservice.event;

import java.util.UUID;

public record InventoryReleaseCommand(
        UUID orderId,
        String productId,
        Integer quantity,
        String reason
) {}