
package com.vikas.orderflow.inventoryservice.messaging;

import com.vikas.orderflow.inventoryservice.event.*;
import com.vikas.orderflow.inventoryservice.service.InventoryService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;



@Service
public class InventoryKafkaConsumer {

    private final InventoryService inventoryService;
    private final InventoryKafkaProducer inventoryKafkaProducer;

    public InventoryKafkaConsumer(InventoryService inventoryService, InventoryKafkaProducer inventoryKafkaProducer) {
        this.inventoryService = inventoryService;
        this.inventoryKafkaProducer=inventoryKafkaProducer;
    }

    @KafkaListener(
            topics = "order.created",
            groupId = "inventory-service-group"
    )
    public void consumeOrderCreatedEvent(OrderCreatedEvent event) {

//        throw new RuntimeException("Testing Kafka Retry and DLT");

        System.out.println("Received Order Created Event:");
        System.out.println("Order ID: " + event.orderId());
        System.out.println("Product ID: " + event.productId());
        System.out.println("Quantity: " + event.quantity());

        try {
            boolean processed = inventoryService.reserveStockIfNotProcessed(
                    event.orderId(),
                    event.productId(),
                    event.quantity()
            );

            if(!processed) {
                return;
            }

            InventoryResultEvent resultEvent = new InventoryResultEvent(
                    event.orderId(),
                    event.customerId(),
                    event.productId(),
                    event.quantity(),
                    event.totalAmount(),
                    "RESERVED",
                    null
            );

            inventoryKafkaProducer.publishInventoryReservedEvent(resultEvent);

            System.out.println("Inventory reserved successfully.");
        } catch (IllegalArgumentException | IllegalStateException exception) {
            InventoryResultEvent resultEvent = new InventoryResultEvent(
                    event.orderId(),
                    event.customerId(),
                    event.productId(),
                    event.quantity(),
                    event.totalAmount(),
                    "REJECTED",
                    exception.getMessage()
            );

            inventoryKafkaProducer.publishInventoryRejectedEvent(resultEvent);

            System.out.println("Inventory reservation rejected: "
                    + exception.getMessage());
        }
    }

    @KafkaListener(
            topics = "inventory.release.requested",
            groupId = "inventory-compensation-service-group",
            containerFactory = "inventoryReleaseKafkaListenerContainerFactory"
    )
    public void consumeInventoryReleaseRequestedEvent(
            InventoryReleaseRequestedEvent event) {

        System.out.println(
                "Received inventory release request for order: "
                        + event.orderId()
        );

        boolean released = inventoryService.releaseStockIfNotProcessed(
                event.paymentId(),
                event.productId(),
                event.quantity()
        );

        // Publish acknowledgement after the inventory operation returns.
        // Also acknowledge duplicates: the original release was already applied.
        InventoryReleaseCompletedEvent completedEvent =
                new InventoryReleaseCompletedEvent(
                        event.paymentId(),
                        event.orderId(),
                        event.productId(),
                        event.quantity()
                );

        inventoryKafkaProducer.publishInventoryReleaseCompletedEvent(
                completedEvent
        );

        if (released) {
            System.out.println("Inventory compensation completed.");
        } else {
            System.out.println("Compensation was already processed.");
        }
    }

    @KafkaListener(
            topics = "order.cancelled",
            groupId = "inventory-order-cancellation-group",
            containerFactory = "orderCancellationKafkaListenerContainerFactory"
    )
    public void consumeOrderCancelledEvent(OrderCancelledEvent event) {

        System.out.println(
                "Received cancellation request for order: " + event.orderId()
        );

        inventoryService.releaseStockForCancellationIfNotProcessed(
                event.cancellationId(),
                event.productId(),
                event.quantity()
        );

        InventoryCancellationCompletedEvent completedEvent =
                new InventoryCancellationCompletedEvent(
                        event.cancellationId(),
                        event.orderId(),
                        event.productId(),
                        event.quantity()
                );

        inventoryKafkaProducer.publishInventoryCancellationCompletedEvent(
                completedEvent
        );

        System.out.println(
                "Inventory cancellation acknowledgement published for order: "
                        + event.orderId()
        );
    }

}
