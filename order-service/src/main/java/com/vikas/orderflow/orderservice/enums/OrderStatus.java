package com.vikas.orderflow.orderservice.enums;

public enum OrderStatus {

    PENDING,
    INVENTORY_RESERVED,
    PAYMENT_COMPLETED,
    PAYMENT_FAILED,
    CONFIRMED,
    REJECTED,
    CANCELLED
}