package com.vikas.orderflow.inventoryservice.dto;

import java.util.UUID;

public record InventoryResponse(
        UUID id,
        String productId,
        Integer availableQuantity,
        Integer reservedQuantity
) {
}