package com.vikas.orderflow.inventoryservice.event;

import java.util.UUID;

public record OrchestratorInventoryResult(
        UUID orderId,
        String status,
        String reason
) {}