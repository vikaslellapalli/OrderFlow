
package com.vikas.orderflow.analytics.model;

import java.math.BigDecimal;

public record CustomerOrderSummary(
        long orderCount,
        BigDecimal totalRevenue
) {

    public static CustomerOrderSummary empty() {
        return new CustomerOrderSummary(
                0,
                BigDecimal.ZERO
        );
    }

    public CustomerOrderSummary add(OrderAnalyticsEvent event) {
        return new CustomerOrderSummary(
                orderCount + 1,
                totalRevenue.add(event.totalAmount())
        );
    }
}
