package com.vikas.orderflow.orderservice.service;

import com.vikas.orderflow.orderservice.entity.OutboxEvent;
import com.vikas.orderflow.orderservice.event.OrderCancelledEvent;
import com.vikas.orderflow.orderservice.event.OrderCreatedEvent;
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
            ObjectMapper objectMapper) {

        this.outboxEventRepository = outboxEventRepository;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public void saveOrderCreatedEvent(OrderCreatedEvent event) {

        try {
            // Convert the Java event object into JSON.
            String payload = objectMapper.writeValueAsString(event);

            // Create an outbox record.
            OutboxEvent outboxEvent = new OutboxEvent(
                    UUID.randomUUID(),
                    "ORDER",
                    event.orderId(),
                    "ORDER_CREATED",
                    "order.created",
                    payload
            );

            // Save the event in PostgreSQL.
            outboxEventRepository.save(outboxEvent);

        } catch (Exception exception) {

            throw new IllegalStateException(
                    "Failed to serialize OrderCreatedEvent",
                    exception
            );
        }
    }


    @Transactional
    public void saveOrderCancelledEvent(OrderCancelledEvent event) {
        try {
            String payload = objectMapper.writeValueAsString(event);

            OutboxEvent outboxEvent = new OutboxEvent(
                    UUID.randomUUID(),
                    "ORDER",
                    event.orderId(),
                    "ORDER_CANCELLED",
                    "order.cancelled",
                    payload
            );

            outboxEventRepository.save(outboxEvent);

        } catch (Exception exception) {
            throw new IllegalStateException(
                    "Failed to serialize order cancelled event",
                    exception
            );
        }
    }

}