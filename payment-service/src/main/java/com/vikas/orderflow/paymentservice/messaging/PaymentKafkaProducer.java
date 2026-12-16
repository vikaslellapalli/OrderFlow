package com.vikas.orderflow.paymentservice.messaging;

import com.vikas.orderflow.paymentservice.event.InventoryReleaseRequestedEvent;
import com.vikas.orderflow.paymentservice.event.OrchestratorPaymentResult;
import com.vikas.orderflow.paymentservice.event.PaymentResultEvent;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class PaymentKafkaProducer {

    private static final String COMPLETED_TOPIC = "payment.completed";
    private static final String FAILED_TOPIC = "payment.failed";
    private static final String INVENTORY_RELEASE_TOPIC =
            "inventory.release.requested";

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public PaymentKafkaProducer(
            KafkaTemplate<String, Object> kafkaTemplate
    ) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publishPaymentCompletedEvent(PaymentResultEvent event) {
        kafkaTemplate.send(
                COMPLETED_TOPIC,
                event.orderId().toString(),
                event
        );
    }

    public void publishPaymentFailedEvent(PaymentResultEvent event) {
        kafkaTemplate.send(
                FAILED_TOPIC,
                event.orderId().toString(),
                event
        );
    }

    public void publishInventoryReleaseRequestedEvent(
            InventoryReleaseRequestedEvent event
    ) {
        kafkaTemplate.send(
                INVENTORY_RELEASE_TOPIC,
                event.orderId().toString(),
                event
        );
    }

    public void publishOrchestratorPaymentResult(
            OrchestratorPaymentResult event
    ) {
        kafkaTemplate.send(
                "orchestration.payment.result",
                event.orderId().toString(),
                event
        );
    }
}