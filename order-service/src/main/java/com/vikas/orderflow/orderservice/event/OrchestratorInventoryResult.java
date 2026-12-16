package com.vikas.orderflow.orderservice.event;

import java.util.UUID;

public record OrchestratorInventoryResult(
        UUID orderId,
        String status,
        String reason
) {}