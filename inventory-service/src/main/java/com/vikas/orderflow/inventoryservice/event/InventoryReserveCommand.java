package com.vikas.orderflow.inventoryservice.event;

import java.util.UUID;

public record InventoryReserveCommand(
        UUID orderId,
        String customerId,
        String productId,
        Integer quantity,
        Double totalAmount
) {}