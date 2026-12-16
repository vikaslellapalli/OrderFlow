
package com.vikas.orderflow.paymentservice.service;

import com.vikas.orderflow.paymentservice.entity.Payment;
import com.vikas.orderflow.paymentservice.enums.PaymentStatus;
import com.vikas.orderflow.paymentservice.event.InventoryReleaseRequestedEvent;
import com.vikas.orderflow.paymentservice.event.InventoryResultEvent;
import com.vikas.orderflow.paymentservice.event.OrchestratorPaymentResult;
import com.vikas.orderflow.paymentservice.event.PaymentResultEvent;
import com.vikas.orderflow.paymentservice.messaging.PaymentKafkaProducer;
import com.vikas.orderflow.paymentservice.repository.PaymentRepository;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PaymentService {

    private final PaymentRepository paymentRepository;
    private final PaymentKafkaProducer paymentKafkaProducer;
    private final boolean forceFailure;

    public PaymentService(
            PaymentRepository paymentRepository,
            PaymentKafkaProducer paymentKafkaProducer,
            @Value("${payment.mock.force-failure:false}") boolean forceFailure
    ) {
        this.paymentRepository = paymentRepository;
        this.paymentKafkaProducer = paymentKafkaProducer;
        this.forceFailure = forceFailure;
    }

    // Existing Saga Choreography flow
    @Transactional
    public void processPayment(InventoryResultEvent event) {
        processPaymentInternal(event, false);
    }

    // New Saga Orchestration flow
    @Transactional
    public OrchestratorPaymentResult processOrchestratedPayment(
            InventoryResultEvent event
    ) {
        return processPaymentInternal(event, true);
    }

    private OrchestratorPaymentResult processPaymentInternal(
            InventoryResultEvent event,
            boolean orchestrated
    ) {

        Payment existingPayment = paymentRepository
                .findByOrderId(event.orderId())
                .orElse(null);

        // Handle duplicate payment command/event
        if (existingPayment != null) {

            if (!orchestrated) {
                publishExistingPaymentResult(existingPayment);

                if (existingPayment.getStatus() == PaymentStatus.FAILED) {
                    requestInventoryRelease(existingPayment, event);
                }
            }

            return buildOrchestratorResult(existingPayment);
        }

        Payment payment = new Payment();

        payment.setOrderId(event.orderId());
        payment.setCustomerId(event.customerId());
        payment.setAmount(event.totalAmount());

        if (forceFailure) {
            payment.setStatus(PaymentStatus.FAILED);
            payment.setFailureReason("Payment declined by mock gateway");
        } else {
            payment.setStatus(PaymentStatus.COMPLETED);
            payment.setFailureReason(null);
        }

        Payment savedPayment = paymentRepository.save(payment);

        PaymentResultEvent resultEvent = new PaymentResultEvent(
                savedPayment.getId(),
                savedPayment.getOrderId(),
                savedPayment.getAmount(),
                savedPayment.getStatus().name(),
                savedPayment.getFailureReason()
        );

        if (savedPayment.getStatus() == PaymentStatus.COMPLETED) {

            if (!orchestrated) {
                paymentKafkaProducer.publishPaymentCompletedEvent(resultEvent);
            }

            System.out.println("Payment completed successfully.");

        } else {

            if (!orchestrated) {
                paymentKafkaProducer.publishPaymentFailedEvent(resultEvent);

                // Compensation is initiated by Payment Service only
                // in the existing choreography flow.
                requestInventoryRelease(savedPayment, event);
            }

            System.out.println(
                    "Payment failed: " + savedPayment.getFailureReason()
            );
        }

        return buildOrchestratorResult(savedPayment);
    }

    private OrchestratorPaymentResult buildOrchestratorResult(
            Payment payment
    ) {
        return new OrchestratorPaymentResult(
                payment.getOrderId(),
                payment.getStatus().name(),
                payment.getFailureReason()
        );
    }

    private void publishExistingPaymentResult(Payment payment) {

        PaymentResultEvent resultEvent = new PaymentResultEvent(
                payment.getId(),
                payment.getOrderId(),
                payment.getAmount(),
                payment.getStatus().name(),
                payment.getFailureReason()
        );

        if (payment.getStatus() == PaymentStatus.COMPLETED) {
            paymentKafkaProducer.publishPaymentCompletedEvent(resultEvent);
        } else {
            paymentKafkaProducer.publishPaymentFailedEvent(resultEvent);
        }
    }

    private void requestInventoryRelease(
            Payment payment,
            InventoryResultEvent inventoryEvent
    ) {

        InventoryReleaseRequestedEvent releaseEvent =
                new InventoryReleaseRequestedEvent(
                        payment.getId(),
                        inventoryEvent.orderId(),
                        inventoryEvent.productId(),
                        inventoryEvent.quantity(),
                        payment.getFailureReason()
                );

        paymentKafkaProducer.publishInventoryReleaseRequestedEvent(
                releaseEvent
        );
    }
}
