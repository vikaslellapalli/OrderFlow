package com.vikas.orderflow.orderservice.enums;

public enum SagaStatus {
    STARTED,
    INVENTORY_PENDING,
    INVENTORY_RESERVED,
    PAYMENT_PENDING,
    COMPLETED,
    COMPENSATION_PENDING,
    COMPENSATED,
    FAILED
}