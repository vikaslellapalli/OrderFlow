package com.vikas.orderflow.orderservice.event;

import java.util.UUID;

public record InventoryReleaseCommand(
        UUID orderId,
        String productId,
        Integer quantity,
        String reason
) {}