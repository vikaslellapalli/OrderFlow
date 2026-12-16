
package com.vikas.orderflow.inventoryservice.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class InventoryKafkaTopicConfig {

    private NewTopic topic(String name) {
        return TopicBuilder.name(name)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic inventoryOrderCreatedDlt() {
        return topic("inventory.order.created.DLT");
    }

    @Bean
    public NewTopic inventoryOrderCancelledDlt() {
        return topic("inventory.order.cancelled.DLT");
    }

    @Bean
    public NewTopic inventoryReleaseRequestedDlt() {
        return topic("inventory.release.requested.DLT");
    }

    // Saga orchestration topics

    @Bean
    public NewTopic orchestrationInventoryReserveTopic() {
        return topic("orchestration.inventory.reserve");
    }

    @Bean
    public NewTopic orchestrationInventoryResultTopic() {
        return topic("orchestration.inventory.result");
    }

    @Bean
    public NewTopic orchestrationInventoryReleaseTopic() {
        return topic("orchestration.inventory.release");
    }

    @Bean
    public NewTopic orchestrationInventoryReleaseResultTopic() {
        return topic("orchestration.inventory.release.result");
    }

    // Orchestration dead-letter topics

    @Bean
    public NewTopic orchestrationInventoryReserveDlt() {
        return topic("inventory.orchestration.inventory.reserve.DLT");
    }

    @Bean
    public NewTopic orchestrationInventoryReleaseDlt() {
        return topic("inventory.orchestration.inventory.release.DLT");
    }
}
