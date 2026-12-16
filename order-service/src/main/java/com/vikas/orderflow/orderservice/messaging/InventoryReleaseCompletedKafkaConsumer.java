package com.vikas.orderflow.orderservice.messaging;

import com.vikas.orderflow.orderservice.event.InventoryReleaseCompletedEvent;
import com.vikas.orderflow.orderservice.service.OrderService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class InventoryReleaseCompletedKafkaConsumer {

    private final OrderService orderService;

    public InventoryReleaseCompletedKafkaConsumer(
            OrderService orderService
    ) {
        this.orderService = orderService;
    }

    @KafkaListener(
            topics = "inventory.release.completed",
            groupId = "order-service-compensation-group",
            containerFactory =
                    "inventoryReleaseCompletedKafkaListenerContainerFactory"
    )
    public void consumeInventoryReleaseCompletedEvent(
            InventoryReleaseCompletedEvent event
    ) {

        System.out.println(
                "Received inventory compensation acknowledgement: "
                        + event.orderId()
        );

        orderService.markCompensationCompleted(event.orderId());
    }
}