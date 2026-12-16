
package com.vikas.orderflow.paymentservice.messaging;

import com.vikas.orderflow.paymentservice.event.InventoryResultEvent;
import com.vikas.orderflow.paymentservice.event.PaymentProcessCommand;
import com.vikas.orderflow.paymentservice.event.OrchestratorPaymentResult;
import com.vikas.orderflow.paymentservice.service.PaymentService;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;

@Service
public class PaymentOrchestratorConsumer {

    private final PaymentService paymentService;
    private final PaymentKafkaProducer paymentKafkaProducer;

    public PaymentOrchestratorConsumer(
            PaymentService paymentService,
            PaymentKafkaProducer paymentKafkaProducer
    ) {
        this.paymentService = paymentService;
        this.paymentKafkaProducer = paymentKafkaProducer;
    }

    @KafkaListener(
            topics = "orchestration.payment.process",
            groupId = "payment-saga-orchestrator-group",
            containerFactory = "paymentOrchestrationListenerFactory"
    )
    public void consumePaymentCommand(PaymentProcessCommand command) {

        System.out.println(
                "Received orchestration payment command: "
                        + command.orderId()
        );

        InventoryResultEvent paymentRequest = new InventoryResultEvent(
                command.orderId(),
                command.customerId(),
                command.productId(),
                command.quantity(),
                BigDecimal.valueOf(command.totalAmount()),
                "RESERVED",
                null
        );

        OrchestratorPaymentResult result =
                paymentService.processOrchestratedPayment(paymentRequest);

        paymentKafkaProducer.publishOrchestratorPaymentResult(result);

        System.out.println(
                "Orchestration payment result published: "
                        + result.status()
        );
    }
}
