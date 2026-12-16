package com.vikas.orderflow.paymentservice.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class PaymentKafkaDltTopicConfig {

    @Bean
    public NewTopic paymentInventoryReservedDlt() {
        return TopicBuilder
                .name("payment.inventory.reserved.DLT")
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic paymentOrchestrationProcessDlt() {
        return TopicBuilder
                .name("payment.orchestration.payment.process.DLT")
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic orchestrationPaymentResultTopic() {
        return TopicBuilder
                .name("orchestration.payment.result")
                .partitions(3)
                .replicas(1)
                .build();
    }
}