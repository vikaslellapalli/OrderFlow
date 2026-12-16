
package com.vikas.orderflow.analytics.model;

import java.math.BigDecimal;

public record ProductOrderSummary(
        long orderCount,
        long totalQuantitySold,
        BigDecimal totalRevenue
) {

    public static ProductOrderSummary empty() {
        return new ProductOrderSummary(
                0,
                0,
                BigDecimal.ZERO
        );
    }

    public ProductOrderSummary add(OrderAnalyticsEvent event) {
        return new ProductOrderSummary(
                orderCount + 1,
                totalQuantitySold + event.quantity(),
                totalRevenue.add(event.totalAmount())
        );
    }
}
