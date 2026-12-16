//
//package com.vikas.orderflow.paymentservice.messaging;
//
//import com.vikas.orderflow.paymentservice.event.InventoryResultEvent;
//import com.vikas.orderflow.paymentservice.service.PaymentService;
//import org.springframework.kafka.annotation.KafkaListener;
//import org.springframework.stereotype.Service;
//
//@Service
//public class PaymentKafkaConsumer {
//
//    private final PaymentService paymentService;
//
//    public PaymentKafkaConsumer(PaymentService paymentService) {
//        this.paymentService = paymentService;
//    }
//
//    @KafkaListener(
//            topics = "inventory.reserved",
//            groupId = "payment-service-group"
//    )
//    public void consumeInventoryReservedEvent(
//            InventoryResultEvent event
//    ) {
//
//        System.out.println("Payment Service received inventory event:");
//
//        System.out.println("Order ID: " + event.orderId());
//        System.out.println("Customer ID: " + event.customerId());
//        System.out.println("Amount: " + event.totalAmount());
//
//        paymentService.processPayment(event);
//    }
//}

package com.vikas.orderflow.paymentservice.messaging;

import com.vikas.orderflow.paymentservice.event.InventoryResultEvent;
import com.vikas.orderflow.paymentservice.service.PaymentService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class PaymentKafkaConsumer {

    private final PaymentService paymentService;
    private final boolean forceConsumerException;

    public PaymentKafkaConsumer(
            PaymentService paymentService,
            @Value("${payment.mock.force-consumer-exception:false}")
            boolean forceConsumerException
    ) {
        this.paymentService = paymentService;
        this.forceConsumerException = forceConsumerException;
    }

    @KafkaListener(
            topics = "inventory.reserved",
            groupId = "payment-service-group"
    )
    public void consumeInventoryReservedEvent(
            InventoryResultEvent event
    ) {

        System.out.println(
                "Payment Service received inventory event: "
                        + event.orderId()
        );

        if (forceConsumerException) {
            throw new RuntimeException(
                    "TEST EXCEPTION: Simulating Payment Service consumer failure"
            );
        }

        paymentService.processPayment(event);
    }
}