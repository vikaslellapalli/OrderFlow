package com.vikas.orderflow.paymentservice.event;

import java.math.BigDecimal;
import java.util.UUID;

public record PaymentResultEvent(
        UUID paymentId,
        UUID orderId,
        BigDecimal amount,
        String status,
        String reason
) {}