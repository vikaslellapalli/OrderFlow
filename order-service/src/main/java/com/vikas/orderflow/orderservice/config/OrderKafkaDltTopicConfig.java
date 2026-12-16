package com.vikas.orderflow.orderservice.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class OrderKafkaDltTopicConfig {

    private NewTopic topic(String name) {
        return TopicBuilder.name(name)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic inventoryReservedDlt() {
        return topic("order.inventory.reserved.DLT");
    }

    @Bean
    public NewTopic inventoryRejectedDlt() {
        return topic("order.inventory.rejected.DLT");
    }

    @Bean
    public NewTopic paymentCompletedDlt() {
        return topic("order.payment.completed.DLT");
    }

    @Bean
    public NewTopic paymentFailedDlt() {
        return topic("order.payment.failed.DLT");
    }

    @Bean
    public NewTopic inventoryReleaseCompletedDlt() {
        return topic("order.inventory.release.completed.DLT");
    }

    @Bean
    public NewTopic inventoryCancellationCompletedDlt() {
        return topic("order.inventory.cancellation.completed.DLT");
    }

    @Bean
    public NewTopic orchestrationInventoryResultDlt() {
        return topic("order.orchestration.inventory.result.DLT");
    }

    @Bean
    public NewTopic orchestrationPaymentResultDlt() {
        return topic("order.orchestration.payment.result.DLT");
    }

    @Bean
    public NewTopic orchestrationInventoryReleaseResultDlt() {
        return topic("order.orchestration.inventory.release.result.DLT");
    }
}