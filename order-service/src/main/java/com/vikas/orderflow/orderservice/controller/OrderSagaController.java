package com.vikas.orderflow.orderservice.controller;

import com.vikas.orderflow.orderservice.service.OrderSagaOrchestrator;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/saga")
public class OrderSagaController {

    private final OrderSagaOrchestrator orchestrator;

    public OrderSagaController(
            OrderSagaOrchestrator orchestrator
    ) {
        this.orchestrator = orchestrator;
    }

    @PostMapping("/orders")
    public ResponseEntity<Map<String, Object>> startSaga(
            @RequestBody SagaOrderRequest request
    ) {
        UUID orderId = UUID.randomUUID();

        orchestrator.startSaga(
                orderId,
                request.customerId(),
                request.productId(),
                request.quantity(),
                request.totalAmount()
        );

        return ResponseEntity.accepted().body(
                Map.of(
                        "orderId", orderId,
                        "sagaStatus", "INVENTORY_PENDING"
                )
        );
    }

    public record SagaOrderRequest(
            String customerId,
            String productId,
            Integer quantity,
            Double totalAmount
    ) {}
}