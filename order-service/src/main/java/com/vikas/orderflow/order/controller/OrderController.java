package com.vikas.orderflow.order.controller;

import com.vikas.orderflow.order.dto.PlaceOrderRequest;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class OrderController {

    @PostMapping("/api/orders")
    public String placeOrder(@Valid @RequestBody PlaceOrderRequest request) {
        return "Order received Successfully for Customer: "+request.getCustomerId();
    }
}
