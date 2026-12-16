package com.vikas.orderflow.inventoryservice.service;

import com.vikas.orderflow.inventoryservice.dto.InventoryResponse;
import com.vikas.orderflow.inventoryservice.entity.Inventory;
import com.vikas.orderflow.inventoryservice.entity.ProcessedEvent;
import com.vikas.orderflow.inventoryservice.repository.InventoryRepository;
import com.vikas.orderflow.inventoryservice.repository.ProcessedEventRepository;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.util.UUID;

@Service
public class InventoryService {

    private final InventoryRepository inventoryRepository;

    private final ProcessedEventRepository processedEventRepository;

    public InventoryService(InventoryRepository inventoryRepository, ProcessedEventRepository processedEventRepository) {
        this.inventoryRepository = inventoryRepository;
        this.processedEventRepository = processedEventRepository;
    }

    @Transactional
    public InventoryResponse addInventory(
            String productId,
            Integer availableQuantity
    ) {

        if (inventoryRepository.findByProductId(productId).isPresent()) {
            throw new ResponseStatusException(
                    HttpStatus.CONFLICT,
                    "Product already exists in inventory: " + productId
            );
        }

        Inventory inventory = new Inventory();

        inventory.setProductId(productId);
        inventory.setAvailableQuantity(availableQuantity);
        inventory.setReservedQuantity(0);

        Inventory savedInventory = inventoryRepository.save(inventory);

        return new InventoryResponse(
                savedInventory.getId(),
                savedInventory.getProductId(),
                savedInventory.getAvailableQuantity(),
                savedInventory.getReservedQuantity()
        );
    }

    @Transactional
    public void reserveStock(String productId, Integer quantity) {

        Inventory inventory = inventoryRepository.findByProductId(productId)
                .orElseThrow(() ->
                        new IllegalArgumentException(
                                "Product not found: " + productId
                        )
                );

        if (inventory.getAvailableQuantity() < quantity) {
            throw new IllegalStateException(
                    "Insufficient stock for product: " + productId
            );
        }

        inventory.setAvailableQuantity(
                inventory.getAvailableQuantity() - quantity
        );

        inventory.setReservedQuantity(
                inventory.getReservedQuantity() + quantity
        );

        inventoryRepository.save(inventory);
    }

    @Transactional
    public boolean reserveStockIfNotProcessed(
            UUID orderId,
            String productId,
            Integer quantity) {
        if (processedEventRepository.existsById(orderId)) {
            System.out.println(
                    "Duplicate order event received. Skipping reservation: " + orderId
            );
            return false;
        }

        // Step 2: Reserve inventory using the existing business logic.
        reserveStock(productId, quantity);

        // Step 3: Record the successfully processed event.
        ProcessedEvent processedEvent = new ProcessedEvent(
                orderId,
                "ORDER_CREATED"
        );

        processedEventRepository.save(processedEvent);

        return true;

    }


    @Transactional
    public boolean releaseStockIfNotProcessed(
            UUID paymentId,
            String productId,
            Integer quantity) {

        // 1. Check whether this compensation was already processed.
        if (processedEventRepository.existsById(paymentId)) {

            System.out.println(
                    "Duplicate inventory release request. Skipping: "
                            + paymentId
            );

            return false;
        }

        // 2. Find the product inventory.
        Inventory inventory = inventoryRepository
                .findByProductId(productId)
                .orElseThrow(() ->
                        new IllegalArgumentException(
                                "Product not found: " + productId
                        )
                );

        // 3. Make sure enough stock is reserved.
        if (inventory.getReservedQuantity() < quantity) {
            throw new IllegalStateException(
                    "Not enough reserved stock to release"
            );
        }

        // 4. Release the reserved stock.
        inventory.setReservedQuantity(
                inventory.getReservedQuantity() - quantity
        );

        inventory.setAvailableQuantity(
                inventory.getAvailableQuantity() + quantity
        );

        inventoryRepository.save(inventory);

        // 5. Record the compensation event.
        ProcessedEvent processedEvent = new ProcessedEvent(
                paymentId,
                "PAYMENT_FAILED_RELEASE"
        );

        processedEventRepository.save(processedEvent);

        System.out.println(
                "Inventory released successfully for order: " + paymentId
        );

        return true;
    }

    @Transactional
    public boolean releaseStockForCancellationIfNotProcessed(
            UUID cancellationId,
            String productId,
            Integer quantity
    ) {
        if (processedEventRepository.existsById(cancellationId)) {
            System.out.println(
                    "Cancellation already processed: " + cancellationId
            );
            return false;
        }

        Inventory inventory = inventoryRepository.findByProductId(productId)
                .orElseThrow(() ->
                        new IllegalArgumentException(
                                "Product inventory not found: " + productId
                        )
                );

        if (inventory.getReservedQuantity() < quantity) {
            throw new IllegalStateException(
                    "Insufficient reserved stock to cancel this order"
            );
        }

        inventory.setReservedQuantity(
                inventory.getReservedQuantity() - quantity
        );

        inventory.setAvailableQuantity(
                inventory.getAvailableQuantity() + quantity
        );

        inventoryRepository.save(inventory);

        processedEventRepository.save(
                new ProcessedEvent(
                        cancellationId,
                        "ORDER_CANCELLED_RELEASE"
                )
        );

        System.out.println(
                "Stock released successfully for cancellation: "
                        + cancellationId
        );

        return true;
    }
}