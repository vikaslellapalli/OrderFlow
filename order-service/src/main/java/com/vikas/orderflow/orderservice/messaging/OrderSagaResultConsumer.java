
package com.vikas.orderflow.orderservice.messaging;

import com.vikas.orderflow.orderservice.event.*;
import com.vikas.orderflow.orderservice.service.OrderSagaOrchestrator;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class OrderSagaResultConsumer {

    private final OrderSagaOrchestrator orchestrator;

    public OrderSagaResultConsumer(
            OrderSagaOrchestrator orchestrator
    ) {
        this.orchestrator = orchestrator;
    }

    @KafkaListener(
            topics = "orchestration.inventory.result",
            groupId = "order-saga-orchestrator-group",
            containerFactory = "sagaInventoryResultListenerFactory"
    )
    public void consumeInventoryResult(
            OrchestratorInventoryResult event
    ) {
        orchestrator.handleInventoryResult(event);
    }

    @KafkaListener(
            topics = "orchestration.payment.result",
            groupId = "order-saga-orchestrator-group",
            containerFactory = "sagaPaymentResultListenerFactory"
    )
    public void consumePaymentResult(
            OrchestratorPaymentResult event
    ) {
        orchestrator.handlePaymentResult(event);
    }

    @KafkaListener(
            topics = "orchestration.inventory.release.result",
            groupId = "order-saga-orchestrator-group",
            containerFactory = "sagaReleaseResultListenerFactory"
    )
    public void consumeReleaseResult(
            OrchestratorInventoryReleaseResult event
    ) {
        orchestrator.handleInventoryReleaseResult(event);
    }
}
