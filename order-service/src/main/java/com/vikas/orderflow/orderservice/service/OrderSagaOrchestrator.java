
package com.vikas.orderflow.orderservice.service;

import com.vikas.orderflow.orderservice.entity.Order;
import com.vikas.orderflow.orderservice.entity.OrderSaga;
import com.vikas.orderflow.orderservice.enums.CompensationStatus;
import com.vikas.orderflow.orderservice.enums.OrderStatus;
import com.vikas.orderflow.orderservice.enums.SagaStatus;
import com.vikas.orderflow.orderservice.event.InventoryReleaseCommand;
import com.vikas.orderflow.orderservice.event.InventoryReserveCommand;
import com.vikas.orderflow.orderservice.event.OrchestratorInventoryReleaseResult;
import com.vikas.orderflow.orderservice.event.OrchestratorInventoryResult;
import com.vikas.orderflow.orderservice.event.OrchestratorPaymentResult;
import com.vikas.orderflow.orderservice.event.PaymentProcessCommand;
import com.vikas.orderflow.orderservice.repository.OrderRepository;
import com.vikas.orderflow.orderservice.repository.OrderSagaRepository;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.UUID;

@Service
public class OrderSagaOrchestrator {

    private final OrderSagaRepository sagaRepository;
    private final OrderRepository orderRepository;
    private final OutboxService outboxService;

    public OrderSagaOrchestrator(
            OrderSagaRepository sagaRepository,
            OrderRepository orderRepository,
            OutboxService outboxService
    ) {
        this.sagaRepository = sagaRepository;
        this.orderRepository = orderRepository;
        this.outboxService = outboxService;
    }

    @Transactional
    public void startSaga(
            UUID orderId,
            String customerId,
            String productId,
            Integer quantity,
            Double totalAmount
    ) {

        if (sagaRepository.existsById(orderId)) {
            throw new IllegalStateException(
                    "Saga already exists for order: " + orderId
            );
        }

        // 1. Create the Order.
        Order order = new Order();

        order.setId(orderId);
        order.setCustomerId(customerId);
        order.setProductId(productId);
        order.setQuantity(quantity);
        order.setTotalAmount(BigDecimal.valueOf(totalAmount));
        order.setStatus(OrderStatus.PENDING);
        order.setCompensationStatus(
                CompensationStatus.NOT_REQUIRED
        );

        orderRepository.save(order);

        // 2. Create the Saga.
        OrderSaga saga = new OrderSaga(
                orderId,
                customerId,
                productId,
                quantity,
                totalAmount
        );

        saga.setStatus(SagaStatus.INVENTORY_PENDING);

        sagaRepository.save(saga);

        // 3. Save the inventory command in the outbox.
        InventoryReserveCommand command =
                new InventoryReserveCommand(
                        orderId,
                        customerId,
                        productId,
                        quantity,
                        totalAmount
                );

        outboxService.saveInventoryReserveCommand(command);
    }

    @Transactional
    public void handleInventoryResult(
            OrchestratorInventoryResult event
    ) {

        OrderSaga saga = getSaga(event.orderId());

        // Ignore duplicate or late results.
        if (saga.getStatus() != SagaStatus.INVENTORY_PENDING) {
            return;
        }

        Order order = getOrder(event.orderId());

        if ("RESERVED".equals(event.status())) {

            order.setStatus(OrderStatus.INVENTORY_RESERVED);
            orderRepository.save(order);

            saga.setStatus(SagaStatus.PAYMENT_PENDING);
            sagaRepository.save(saga);

            // Start payment processing through the outbox.
            PaymentProcessCommand command =
                    new PaymentProcessCommand(
                            saga.getOrderId(),
                            saga.getCustomerId(),
                            saga.getProductId(),
                            saga.getQuantity(),
                            saga.getTotalAmount()
                    );

            outboxService.savePaymentProcessCommand(command);

        } else if ("REJECTED".equals(event.status())) {

            order.setStatus(OrderStatus.REJECTED);
            orderRepository.save(order);

            saga.setStatus(SagaStatus.FAILED);
            sagaRepository.save(saga);

        } else {

            throw new IllegalArgumentException(
                    "Unknown inventory result status: "
                            + event.status()
            );
        }
    }

    @Transactional
    public void handlePaymentResult(
            OrchestratorPaymentResult event
    ) {

        OrderSaga saga = getSaga(event.orderId());

        if (saga.getStatus() != SagaStatus.PAYMENT_PENDING) {
            return;
        }

        Order order = getOrder(event.orderId());

        if ("COMPLETED".equals(event.status())) {

            order.setStatus(OrderStatus.PAYMENT_COMPLETED);
            orderRepository.save(order);

            saga.setStatus(SagaStatus.COMPLETED);
            sagaRepository.save(saga);

        } else if ("FAILED".equals(event.status())) {

            order.setStatus(OrderStatus.PAYMENT_FAILED);

            order.setCompensationStatus(
                    CompensationStatus.PENDING
            );

            orderRepository.save(order);

            saga.setStatus(SagaStatus.COMPENSATION_PENDING);
            sagaRepository.save(saga);

            // Payment failed: release the reserved inventory.
            InventoryReleaseCommand command =
                    new InventoryReleaseCommand(
                            saga.getOrderId(),
                            saga.getProductId(),
                            saga.getQuantity(),
                            "PAYMENT_FAILED"
                    );

            outboxService.saveInventoryReleaseCommand(command);

        } else {

            throw new IllegalArgumentException(
                    "Unknown payment result status: "
                            + event.status()
            );
        }
    }

    @Transactional
    public void handleInventoryReleaseResult(
            OrchestratorInventoryReleaseResult event
    ) {

        OrderSaga saga = getSaga(event.orderId());

        if (saga.getStatus() != SagaStatus.COMPENSATION_PENDING) {
            return;
        }

        if (event.released()) {

            saga.setStatus(SagaStatus.COMPENSATED);
            sagaRepository.save(saga);

            Order order = getOrder(event.orderId());

            order.setCompensationStatus(
                    CompensationStatus.COMPLETED
            );

            orderRepository.save(order);
        }
    }

    private OrderSaga getSaga(UUID orderId) {

        return sagaRepository.findById(orderId)
                .orElseThrow(() ->
                        new IllegalArgumentException(
                                "Saga not found: " + orderId
                        )
                );
    }

    private Order getOrder(UUID orderId) {

        return orderRepository.findById(orderId)
                .orElseThrow(() ->
                        new IllegalArgumentException(
                                "Order not found: " + orderId
                        )
                );
    }
}
