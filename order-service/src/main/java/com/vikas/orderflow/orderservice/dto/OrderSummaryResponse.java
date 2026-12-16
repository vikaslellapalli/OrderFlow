package com.vikas.orderflow.orderservice.dto;

import java.util.UUID;

public record OrderSummaryResponse (
        UUID orderId,
        String customerId
){

}
