package com.vikas.orderflow.orderservice.messaging;


import com.vikas.orderflow.orderservice.event.InventoryResultEvent;
import com.vikas.orderflow.orderservice.service.OrderService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class InventoryResultKafkaConsumer {
    private OrderService orderService;

    public InventoryResultKafkaConsumer(OrderService orderService) {
        this.orderService = orderService;
    }

    @KafkaListener(
            topics = {
                    "inventory.reserved",
                    "inventory.rejected"
            },
            groupId = "order-service-group"
    )
    public void consumeInventoryResultEvent(InventoryResultEvent event) {
        System.out.println("Received Inventory Result Event:");
        System.out.println("Order ID: " + event.orderId());
        System.out.println("Product ID: " + event.productId());
        System.out.println("Status: " + event.status());

        orderService.updateInventoryStatus(
                event.orderId(),
                event.status()
        );
    }
}
