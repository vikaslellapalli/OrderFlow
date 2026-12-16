
package com.vikas.orderflow.inventoryservice.messaging;

import com.vikas.orderflow.inventoryservice.event.InventoryCancellationCompletedEvent;
import com.vikas.orderflow.inventoryservice.event.InventoryReleaseCompletedEvent;
import com.vikas.orderflow.inventoryservice.event.InventoryResultEvent;
import com.vikas.orderflow.inventoryservice.event.OrchestratorInventoryReleaseResult;
import com.vikas.orderflow.inventoryservice.event.OrchestratorInventoryResult;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class InventoryKafkaProducer {

    private static final String RESERVED_TOPIC = "inventory.reserved";
    private static final String REJECTED_TOPIC = "inventory.rejected";
    private static final String RELEASE_TOPIC = "inventory.release.completed";

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public InventoryKafkaProducer(
            KafkaTemplate<String, Object> kafkaTemplate
    ) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publishInventoryReservedEvent(InventoryResultEvent event) {
        kafkaTemplate.send(
                RESERVED_TOPIC,
                event.orderId().toString(),
                event
        );
    }

    public void publishInventoryRejectedEvent(InventoryResultEvent event) {
        kafkaTemplate.send(
                REJECTED_TOPIC,
                event.orderId().toString(),
                event
        );
    }

    public void publishInventoryReleaseCompletedEvent(
            InventoryReleaseCompletedEvent event
    ) {
        kafkaTemplate.send(
                RELEASE_TOPIC,
                event.orderId().toString(),
                event
        );
    }

    public void publishInventoryCancellationCompletedEvent(
            InventoryCancellationCompletedEvent event
    ) {
        kafkaTemplate.send(
                "inventory.cancellation.completed",
                event.orderId().toString(),
                event
        );
    }

    // Saga orchestration result publishers

    public void publishOrchestratorInventoryResult(
            OrchestratorInventoryResult event
    ) {
        kafkaTemplate.send(
                "orchestration.inventory.result",
                event.orderId().toString(),
                event
        );
    }

    public void publishOrchestratorInventoryReleaseResult(
            OrchestratorInventoryReleaseResult event
    ) {
        kafkaTemplate.send(
                "orchestration.inventory.release.result",
                event.orderId().toString(),
                event
        );
    }

}
