package com.vikas.orderflow.orderservice.config;

import com.vikas.orderflow.orderservice.event.InventoryReleaseCompletedEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class InventoryReleaseCompletedConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean
    public ConsumerFactory<String, InventoryReleaseCompletedEvent>
    inventoryReleaseCompletedConsumerFactory() {

        Map<String, Object> properties = new HashMap<>();

        properties.put(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                bootstrapServers
        );

        properties.put(
                ConsumerConfig.GROUP_ID_CONFIG,
                "order-service-compensation-group"
        );

        properties.put(
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                "earliest"
        );

        JacksonJsonDeserializer<InventoryReleaseCompletedEvent> deserializer =
                new JacksonJsonDeserializer<>(
                        InventoryReleaseCompletedEvent.class
                );

        deserializer.addTrustedPackages(
                "com.vikas.orderflow.orderservice.event"
        );

        deserializer.setUseTypeHeaders(false);

        return new DefaultKafkaConsumerFactory<>(
                properties,
                new StringDeserializer(),
                deserializer
        );
    }

    @Bean(name = "inventoryReleaseCompletedKafkaListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, InventoryReleaseCompletedEvent>
    inventoryReleaseCompletedKafkaListenerContainerFactory() {

        ConcurrentKafkaListenerContainerFactory<String, InventoryReleaseCompletedEvent>
                factory = new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(
                inventoryReleaseCompletedConsumerFactory()
        );

        return factory;
    }
}