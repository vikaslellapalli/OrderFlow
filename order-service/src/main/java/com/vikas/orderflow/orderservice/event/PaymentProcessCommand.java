package com.vikas.orderflow.orderservice.event;

import java.util.UUID;

public record PaymentProcessCommand(
        UUID orderId,
        String customerId,
        String productId,
        Integer quantity,
        Double totalAmount
) {}