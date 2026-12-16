
package com.vikas.orderflow.analytics.controller;

import com.vikas.orderflow.analytics.model.CustomerOrderSummary;
import com.vikas.orderflow.analytics.model.ProductOrderSummary;
import com.vikas.orderflow.analytics.service.AnalyticsQueryService;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/analytics")
public class AnalyticsController {

    private final AnalyticsQueryService analyticsQueryService;

    public AnalyticsController(
            AnalyticsQueryService analyticsQueryService) {

        this.analyticsQueryService = analyticsQueryService;
    }

    @GetMapping("/customers/{customerId}")
    public ResponseEntity<CustomerOrderSummary> getCustomerAnalytics(
            @PathVariable String customerId) {

        return analyticsQueryService
                .getCustomerAnalytics(customerId)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @GetMapping("/products/{productId}")
    public ResponseEntity<ProductOrderSummary> getProductAnalytics(
            @PathVariable String productId) {

        return analyticsQueryService
                .getProductAnalytics(productId)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @GetMapping("/customers")
    public List<CustomerOrderSummary> getAllCustomerAnalytics() {

        return analyticsQueryService.getAllCustomerAnalytics();
    }

    @GetMapping("/products")
    public List<ProductOrderSummary> getAllProductAnalytics() {

        return analyticsQueryService.getAllProductAnalytics();
    }
}
