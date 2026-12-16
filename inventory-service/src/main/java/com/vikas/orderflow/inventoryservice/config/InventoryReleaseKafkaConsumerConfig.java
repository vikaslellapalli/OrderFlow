package com.vikas.orderflow.inventoryservice.config;

import com.vikas.orderflow.inventoryservice.event.InventoryReleaseRequestedEvent;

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
public class InventoryReleaseKafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean
    public ConsumerFactory<String, InventoryReleaseRequestedEvent>
    inventoryReleaseConsumerFactory() {

        Map<String, Object> properties = new HashMap<>();

        properties.put(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                bootstrapServers
        );

        properties.put(
                ConsumerConfig.GROUP_ID_CONFIG,
                "inventory-compensation-service-group"
        );

        properties.put(
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                "earliest"
        );

        JacksonJsonDeserializer<InventoryReleaseRequestedEvent> deserializer =
                new JacksonJsonDeserializer<>(
                        InventoryReleaseRequestedEvent.class
                );

        deserializer.addTrustedPackages(
                "com.vikas.orderflow.inventoryservice.event"
        );

        deserializer.setUseTypeHeaders(false);

        return new DefaultKafkaConsumerFactory<>(
                properties,
                new StringDeserializer(),
                deserializer
        );
    }

    @Bean(name = "inventoryReleaseKafkaListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, InventoryReleaseRequestedEvent>
    inventoryReleaseKafkaListenerContainerFactory() {

        ConcurrentKafkaListenerContainerFactory<String, InventoryReleaseRequestedEvent>
                factory = new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(inventoryReleaseConsumerFactory());

        return factory;
    }
}