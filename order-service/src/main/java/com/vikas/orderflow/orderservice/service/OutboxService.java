
package com.vikas.orderflow.orderservice.service;

import com.vikas.orderflow.orderservice.entity.OutboxEvent;
import com.vikas.orderflow.orderservice.event.InventoryReleaseCommand;
import com.vikas.orderflow.orderservice.event.InventoryReserveCommand;
import com.vikas.orderflow.orderservice.event.OrderCancelledEvent;
import com.vikas.orderflow.orderservice.event.OrderCreatedEvent;
import com.vikas.orderflow.orderservice.event.PaymentProcessCommand;
import com.vikas.orderflow.orderservice.repository.OutboxEventRepository;

import tools.jackson.databind.ObjectMapper;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
public class OutboxService {

    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    public OutboxService(
            OutboxEventRepository outboxEventRepository,
            ObjectMapper objectMapper
    ) {
        this.outboxEventRepository = outboxEventRepository;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public void saveOrderCreatedEvent(OrderCreatedEvent event) {

        saveEvent(
                "ORDER",
                event.orderId(),
                "ORDER_CREATED",
                "order.created",
                event
        );
    }

    @Transactional
    public void saveOrderCancelledEvent(OrderCancelledEvent event) {

        saveEvent(
                "ORDER",
                event.orderId(),
                "ORDER_CANCELLED",
                "order.cancelled",
                event
        );
    }

    @Transactional
    public void saveInventoryReserveCommand(
            InventoryReserveCommand event
    ) {
        saveEvent(
                "ORDER_SAGA",
                event.orderId(),
                "INVENTORY_RESERVE_COMMAND",
                "orchestration.inventory.reserve",
                event
        );
    }

    @Transactional
    public void savePaymentProcessCommand(
            PaymentProcessCommand event
    ) {
        saveEvent(
                "ORDER_SAGA",
                event.orderId(),
                "PAYMENT_PROCESS_COMMAND",
                "orchestration.payment.process",
                event
        );
    }

    @Transactional
    public void saveInventoryReleaseCommand(
            InventoryReleaseCommand event
    ) {
        saveEvent(
                "ORDER_SAGA",
                event.orderId(),
                "INVENTORY_RELEASE_COMMAND",
                "orchestration.inventory.release",
                event
        );
    }

    private void saveEvent(
            String aggregateType,
            UUID aggregateId,
            String eventType,
            String topic,
            Object event
    ) {

        try {

            String payload =
                    objectMapper.writeValueAsString(event);

            OutboxEvent outboxEvent = new OutboxEvent(
                    UUID.randomUUID(),
                    aggregateType,
                    aggregateId,
                    eventType,
                    topic,
                    payload
            );

            outboxEventRepository.save(outboxEvent);

        } catch (Exception exception) {

            throw new IllegalStateException(
                    "Failed to serialize event: " + eventType,
                    exception
            );
        }
    }
}
