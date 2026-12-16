package com.vikas.orderflow.paymentservice.messaging;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class PaymentDltConsumer {

    @KafkaListener(
            topics = "payment.inventory.reserved.DLT",
            groupId = "payment-dlt-consumer-group"
    )
    public void consumeFailedEvent(
            ConsumerRecord<String, Object> record
    ) {

        System.err.println("========== PAYMENT DLT ==========");

        Header originalTopic = record.headers()
                .lastHeader("kafka_dlt-original-topic");

        System.err.println("Original topic: "
                + (originalTopic == null
                ? "Unknown"
                : new String(originalTopic.value())));

        System.err.println("DLT topic: " + record.topic());
        System.err.println("Partition: " + record.partition());
        System.err.println("Offset: " + record.offset());
        System.err.println("Key: " + record.key());
        System.err.println("Failed event: " + record.value());

        System.err.println("=================================");
    }
}