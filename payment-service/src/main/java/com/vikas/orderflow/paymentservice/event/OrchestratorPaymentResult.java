package com.vikas.orderflow.paymentservice.event;

import java.util.UUID;

public record OrchestratorPaymentResult(
        UUID orderId,
        String status,
        String reason
) {}