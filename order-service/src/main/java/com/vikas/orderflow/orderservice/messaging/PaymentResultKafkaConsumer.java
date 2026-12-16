package com.vikas.orderflow.orderservice.messaging;

import com.vikas.orderflow.orderservice.event.PaymentResultEvent;
import com.vikas.orderflow.orderservice.service.OrderService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class PaymentResultKafkaConsumer {

    private final OrderService orderService;

    public PaymentResultKafkaConsumer(OrderService orderService) {
        this.orderService = orderService;
    }

    @KafkaListener(
            topics = {
                    "payment.completed",
                    "payment.failed"
            },
            groupId = "order-service-group",
            containerFactory = "paymentKafkaListenerContainerFactory"
    )
    public void consumePaymentResultEvent(PaymentResultEvent event) {

        System.out.println("Received Payment Result Event:");

        System.out.println("Payment ID: " + event.paymentId());
        System.out.println("Order ID: " + event.orderId());
        System.out.println("Amount: " + event.amount());
        System.out.println("Status: " + event.status());

        orderService.updatePaymentStatus(
                event.orderId(),
                event.status()
        );
    }
}
