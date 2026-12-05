package com.vikas.orderflow.order.dto;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;

import java.util.List;

public class PlaceOrderRequest {

    @NotBlank(message = "customerId is required")
    private String customerId;

    @NotBlank(message = "region is required")
    private String region;

    @NotEmpty(message = "an order needs at least one item")
    @Valid
    private List<OrderItem> items;

    private String notes;

    public String getRegion() {
        return region;
    }

    public void setRegion(String region) {
        this.region = region;
    }

    public List<OrderItem> getItems() {
        return items;
    }

    public void setItems(List<OrderItem> items) {
        this.items = items;
    }

    public String getNotes() {
        return notes;
    }

    public void setNotes(String notes) {
        this.notes = notes;
    }


    public PlaceOrderRequest(){}

    public PlaceOrderRequest(String customerId, String region, List<OrderItem> items, String notes) {
        this.customerId = customerId;
        this.region = region;
        this.items = items;
        this.notes = notes;
    }

    public String getCustomerId(){
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId=customerId;
    }


}
