
package com.vikas.orderflow.inventoryservice.messaging;

import com.vikas.orderflow.inventoryservice.event.InventoryReleaseCommand;
import com.vikas.orderflow.inventoryservice.event.InventoryReserveCommand;
import com.vikas.orderflow.inventoryservice.event.OrchestratorInventoryReleaseResult;
import com.vikas.orderflow.inventoryservice.event.OrchestratorInventoryResult;
import com.vikas.orderflow.inventoryservice.service.InventoryService;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

@Service
public class InventoryOrchestrationConsumer {

    private final InventoryService inventoryService;
    private final InventoryKafkaProducer inventoryKafkaProducer;

    public InventoryOrchestrationConsumer(
            InventoryService inventoryService,
            InventoryKafkaProducer inventoryKafkaProducer
    ) {
        this.inventoryService = inventoryService;
        this.inventoryKafkaProducer = inventoryKafkaProducer;
    }

    @KafkaListener(
            topics = "orchestration.inventory.reserve",
            groupId = "inventory-orchestration-group",
            containerFactory = "inventoryOrchestrationReserveListenerFactory"
    )
    public void consumeReserveCommand(InventoryReserveCommand event) {

        System.out.println(
                "Received orchestration inventory reservation for order: "
                        + event.orderId()
        );

        try {
            inventoryService.reserveStockIfNotProcessed(
                    event.orderId(),
                    event.productId(),
                    event.quantity()
            );

            OrchestratorInventoryResult result =
                    new OrchestratorInventoryResult(
                            event.orderId(),
                            "RESERVED",
                            null
                    );

            inventoryKafkaProducer.publishOrchestratorInventoryResult(result);

        } catch (IllegalArgumentException | IllegalStateException exception) {

            OrchestratorInventoryResult result =
                    new OrchestratorInventoryResult(
                            event.orderId(),
                            "REJECTED",
                            exception.getMessage()
                    );

            inventoryKafkaProducer.publishOrchestratorInventoryResult(result);
        }
    }

    @KafkaListener(
            topics = "orchestration.inventory.release",
            groupId = "inventory-orchestration-release-group",
            containerFactory = "inventoryOrchestrationReleaseListenerFactory"
    )
    public void consumeReleaseCommand(InventoryReleaseCommand event) {

        System.out.println(
                "Received orchestration inventory release command: "
                        + event.orderId()
        );

        UUID releaseEventId = UUID.nameUUIDFromBytes(
                (event.orderId() + ":ORCHESTRATION_RELEASE")
                        .getBytes(StandardCharsets.UTF_8)
        );

        boolean released = inventoryService.releaseStockIfNotProcessed(
                releaseEventId,
                event.productId(),
                event.quantity()
        );

        inventoryKafkaProducer.publishOrchestratorInventoryReleaseResult(
                new OrchestratorInventoryReleaseResult(
                        event.orderId(),
                        true
                )
        );

        System.out.println(
                released
                        ? "Orchestration compensation completed."
                        : "Orchestration compensation was already processed."
        );
    }
}
