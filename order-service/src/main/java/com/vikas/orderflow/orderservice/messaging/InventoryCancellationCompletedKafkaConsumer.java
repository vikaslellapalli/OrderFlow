package com.vikas.orderflow.orderservice.messaging;

import com.vikas.orderflow.orderservice.event.InventoryCancellationCompletedEvent;
import com.vikas.orderflow.orderservice.service.OrderService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class InventoryCancellationCompletedKafkaConsumer {

    private final OrderService orderService;

    public InventoryCancellationCompletedKafkaConsumer(
            OrderService orderService
    ) {
        this.orderService = orderService;
    }

    @KafkaListener(
            topics = "inventory.cancellation.completed",
            groupId = "order-service-cancellation-group",
            containerFactory =
                    "inventoryCancellationCompletedKafkaListenerContainerFactory"
    )
    public void consumeInventoryCancellationCompletedEvent(
            InventoryCancellationCompletedEvent event
    ) {

        System.out.println(
                "Received inventory cancellation acknowledgement for order: "
                        + event.orderId()
        );

        orderService.markCompensationCompleted(event.orderId());
    }
}