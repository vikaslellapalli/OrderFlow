
package com.vikas.orderflow.orderservice.service;

import com.vikas.orderflow.orderservice.dto.CreateOrderRequest;
import com.vikas.orderflow.orderservice.dto.OrderResponse;
import com.vikas.orderflow.orderservice.dto.OrderSummaryResponse;
import com.vikas.orderflow.orderservice.entity.Order;
import com.vikas.orderflow.orderservice.enums.CompensationStatus;
import com.vikas.orderflow.orderservice.enums.OrderStatus;
import com.vikas.orderflow.orderservice.event.OrderCancelledEvent;
import com.vikas.orderflow.orderservice.event.OrderCreatedEvent;
import com.vikas.orderflow.orderservice.repository.OrderRepository;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.util.Optional;
import java.util.Set;
import java.util.UUID;

@Service
public class OrderService {

    private final OrderRepository orderRepository;
    private final OutboxService outboxService;

    public OrderService(
            OrderRepository orderRepository,
            OutboxService outboxService
    ) {
        this.orderRepository = orderRepository;
        this.outboxService = outboxService;
    }

    public OrderResponse createOrder(CreateOrderRequest request) {

        // 1. Create the order Entity
        Order order = new Order();

        order.setCustomerId(request.getCustomerId());
        order.setProductId(request.getProductId());
        order.setQuantity(request.getQuantity());
        order.setTotalAmount(request.getTotalAmount());
        order.setStatus(OrderStatus.PENDING);

        // 2. Save the order in PostgreSQL.
        Order saveOrder = orderRepository.save(order);

        // 3. Create the Kafka event.
        OrderCreatedEvent event = new OrderCreatedEvent(
                saveOrder.getId(),
                saveOrder.getCustomerId(),
                saveOrder.getProductId(),
                saveOrder.getQuantity(),
                saveOrder.getTotalAmount(),
                request.getOrderSource()
        );

        // 4. Save the event in the outbox table.
        outboxService.saveOrderCreatedEvent(event);


        // 5. Return the order response.
        return new OrderResponse(
                saveOrder.getId(),
                saveOrder.getCustomerId(),
                saveOrder.getProductId(),
                saveOrder.getQuantity(),
                saveOrder.getTotalAmount(),
                saveOrder.getStatus()
        );
    }

    public Optional<OrderResponse> getOrderById(UUID orderId) {
        return orderRepository.findById(orderId)
                .map(order -> new OrderResponse(
                        order.getId(),
                        order.getCustomerId(),
                        order.getProductId(),
                        order.getQuantity(),
                        order.getTotalAmount(),
                        order.getStatus()
                ));
    }

    public Page<?> getAllOrders(
            int page,
            int size,
            boolean details,
            String sortBy,
            String direction
    ) {

        if (page < 0) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Page number cannot be negative"
            );
        }

        if (size < 1 || size > 100) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Page size must be between 1 and 100"
            );
        }

        Set<String> allowedFields = Set.of(
                "id",
                "customerId",
                "productId",
                "quantity",
                "totalAmount",
                "status"
        );

        if (!allowedFields.contains(sortBy)) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Invalid sorting field: " + sortBy
            );
        }

        Sort.Direction sortDirection;

        try {
            sortDirection = Sort.Direction.fromString(direction);
        } catch (IllegalArgumentException exception) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Direction must be ASC or DESC"
            );
        }

        Pageable pageable = PageRequest.of(
                page,
                size,
                Sort.by(sortDirection, sortBy)
        );

        if (details) {
            return orderRepository.findAll(pageable)
                    .map(order -> new OrderResponse(
                            order.getId(),
                            order.getCustomerId(),
                            order.getProductId(),
                            order.getQuantity(),
                            order.getTotalAmount(),
                            order.getStatus()
                    ));
        }


        return orderRepository.findAll(pageable)
                .map(order -> new OrderSummaryResponse(
                        order.getId(),
                        order.getCustomerId()
                ));
    }


    @Transactional
    public OrderResponse cancelOrder(UUID orderId) {

        Order order = orderRepository.findById(orderId)
                .orElseThrow(() ->
                        new IllegalArgumentException(
                                "Order not found: " + orderId
                        )
                );

        if (order.getStatus() == OrderStatus.CANCELLED) {
            throw new IllegalStateException(
                    "Order is already cancelled"
            );
        }

        if (order.getStatus() == OrderStatus.PAYMENT_COMPLETED) {
            throw new IllegalStateException(
                    "Cannot cancel an order after payment completion. Refund workflow is required."
            );
        }

        if (order.getStatus() == OrderStatus.PAYMENT_FAILED
                || order.getStatus() == OrderStatus.REJECTED) {
            throw new IllegalStateException(
                    "This order cannot be cancelled in its current status: "
                            + order.getStatus()
            );
        }

        if (order.getStatus() == OrderStatus.PENDING) {
            throw new IllegalStateException(
                    "Inventory reservation is still processing. "
                            + "Please retry cancellation once the order is INVENTORY_RESERVED."
            );
        }

        if (order.getStatus() == OrderStatus.INVENTORY_RESERVED) {

            order.setStatus(OrderStatus.CANCELLED);
            order.setCompensationStatus(
                    CompensationStatus.PENDING
            );

            orderRepository.save(order);

            OrderCancelledEvent event = new OrderCancelledEvent(
                    UUID.randomUUID(),
                    order.getId(),
                    order.getCustomerId(),
                    order.getProductId(),
                    order.getQuantity(),
                    "CUSTOMER_CANCELLED"
            );

            outboxService.saveOrderCancelledEvent(event);

            return new OrderResponse(
                    order.getId(),
                    order.getCustomerId(),
                    order.getProductId(),
                    order.getQuantity(),
                    order.getTotalAmount(),
                    order.getStatus()
            );
        }

        throw new IllegalStateException(
                "Order cannot be cancelled in its current status: "
                        + order.getStatus()
        );
    }

    @Transactional
    public void updateInventoryStatus(UUID orderId, String inventoryStatus) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() ->
                        new IllegalArgumentException(
                                "Order not found: " + orderId
                        )
                );

        // Ignore duplicate or late inventory results.
        if (order.getStatus() != OrderStatus.PENDING) {
            System.out.println(
                    "Ignoring inventory result because order is not PENDING: "
                            + orderId
            );
            return;
        }

        if ("RESERVED".equals(inventoryStatus)) {

            order.setStatus(OrderStatus.INVENTORY_RESERVED);

        } else if ("REJECTED".equals(inventoryStatus)) {

            order.setStatus(OrderStatus.REJECTED);

        } else {
            throw new IllegalArgumentException(
                    "Unknown inventory status: " + inventoryStatus
            );
        }

        orderRepository.save(order);

        System.out.println(
                "Order status updated to: " + order.getStatus()
        );
    }

    @Transactional
    public void updatePaymentStatus(UUID orderId, String paymentStatus) {

        Order order = orderRepository.findById(orderId)
                .orElseThrow(() ->
                        new IllegalArgumentException(
                                "Order not found: " + orderId
                        )
                );

        // Payment result can arrive before the inventory result.
        if (order.getStatus() != OrderStatus.PENDING &&
                order.getStatus() != OrderStatus.INVENTORY_RESERVED) {

            System.out.println(
                    "Ignoring payment result because order is already in a terminal state: "
                            + order.getStatus()
            );
            return;
        }

        if ("COMPLETED".equals(paymentStatus)) {

            order.setStatus(OrderStatus.PAYMENT_COMPLETED);

        } else if ("FAILED".equals(paymentStatus)) {

            order.setStatus(OrderStatus.PAYMENT_FAILED);

            // Preserve COMPLETED if inventory compensation arrived first.
            if (order.getCompensationStatus()
                    != CompensationStatus.COMPLETED) {
                order.setCompensationStatus(CompensationStatus.PENDING);
            }

        } else {

            throw new IllegalArgumentException(
                    "Unknown payment status: " + paymentStatus
            );
        }

        orderRepository.save(order);

        System.out.println(
                "Order status updated to: " + order.getStatus()
        );
    }

    @Transactional
    public void markCompensationCompleted(UUID orderId) {

        Order order = orderRepository.findById(orderId)
                .orElseThrow(() ->
                        new IllegalArgumentException(
                                "Order not found: " + orderId
                        )
                );

        order.setCompensationStatus(CompensationStatus.COMPLETED);

        orderRepository.save(order);

        System.out.println(
                "Compensation marked COMPLETED for order: " + orderId
        );
    }
}
