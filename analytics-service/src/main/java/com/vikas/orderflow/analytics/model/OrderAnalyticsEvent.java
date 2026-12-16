
package com.vikas.orderflow.analytics.model;

import java.math.BigDecimal;

public record OrderAnalyticsEvent(
        String orderId,
        String customerId,
        String productId,
        Integer quantity,
        BigDecimal totalAmount
) {
}
