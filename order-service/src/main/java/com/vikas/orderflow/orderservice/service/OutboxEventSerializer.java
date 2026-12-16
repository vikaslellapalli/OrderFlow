package com.vikas.orderflow.orderservice.service;

import com.vikas.orderflow.orderservice.event.OrderCancelledEvent;
import com.vikas.orderflow.orderservice.event.OrderCreatedEvent;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
public class OutboxEventSerializer {

    private final ObjectMapper objectMapper;

    public OutboxEventSerializer(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public Object deserialize(String eventType, String payload) {
        return switch (eventType) {
            case "ORDER_CREATED" ->
                    objectMapper.readValue(payload, OrderCreatedEvent.class);

            case "ORDER_CANCELLED" ->
                    objectMapper.readValue(payload, OrderCancelledEvent.class);

            default -> throw new IllegalArgumentException(
                    "Unsupported outbox event type: " + eventType
            );
        };
    }
}