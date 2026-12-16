package com.vikas.orderflow.inventoryservice.messaging;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class InventoryDltConsumer {

    @KafkaListener(
            topics = {
                    "order.created.DLT",
                    "order.cancelled.DLT",
                    "inventory.release.requested.DLT"
            },
            groupId = "inventory-dlt-consumer-group"
    )
    public void consumeFailedEvent(
            ConsumerRecord<String, Object> record
    ) {

        System.err.println("========== DEAD LETTER EVENT ==========");

        System.err.println("Original topic: "
                + record.headers().lastHeader("kafka_dlt-original-topic"));

        System.err.println("Partition: " + record.partition());

        System.err.println("Offset: " + record.offset());

        System.err.println("Key: " + record.key());

        System.err.println("Failed event: " + record.value());

        System.err.println("=======================================");
    }
}