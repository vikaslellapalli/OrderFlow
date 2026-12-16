package com.vikas.orderflow.inventoryservice.controller;

import com.vikas.orderflow.inventoryservice.dto.CreateInventoryRequest;
import com.vikas.orderflow.inventoryservice.dto.InventoryResponse;
import com.vikas.orderflow.inventoryservice.service.InventoryService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/inventory")
public class InventoryController {

    private final InventoryService inventoryService;

    public InventoryController(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    @PostMapping
    public ResponseEntity<InventoryResponse> addInventory(
            @Valid @RequestBody CreateInventoryRequest request
    ) {

        InventoryResponse response = inventoryService.addInventory(
                request.getProductId(),
                request.getAvailableQuantity()
        );

        return ResponseEntity
                .status(HttpStatus.CREATED)
                .body(response);
    }
}