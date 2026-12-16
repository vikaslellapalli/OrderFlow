package com.vikas.orderflow.orderservice.event;

import java.util.UUID;

public record OrchestratorPaymentResult(
        UUID orderId,
        String status,
        String reason
) {}