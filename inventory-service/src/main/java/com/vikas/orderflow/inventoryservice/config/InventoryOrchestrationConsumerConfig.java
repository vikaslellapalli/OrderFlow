
package com.vikas.orderflow.inventoryservice.config;

import com.vikas.orderflow.inventoryservice.event.InventoryReleaseCommand;
import com.vikas.orderflow.inventoryservice.event.InventoryReserveCommand;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class InventoryOrchestrationConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    private Map<String, Object> consumerProperties(String groupId) {
        Map<String, Object> properties = new HashMap<>();

        properties.put(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                bootstrapServers
        );

        properties.put(
                ConsumerConfig.GROUP_ID_CONFIG,
                groupId
        );

        properties.put(
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                "earliest"
        );

        return properties;
    }

    @Bean
    public ConsumerFactory<String, InventoryReserveCommand>
    inventoryOrchestrationReserveConsumerFactory() {

        JacksonJsonDeserializer<InventoryReserveCommand> deserializer =
                new JacksonJsonDeserializer<>(
                        InventoryReserveCommand.class
                );

        deserializer.addTrustedPackages(
                "com.vikas.orderflow.inventoryservice.event"
        );

        deserializer.setUseTypeHeaders(false);

        return new DefaultKafkaConsumerFactory<>(
                consumerProperties("inventory-orchestration-group"),
                new StringDeserializer(),
                deserializer
        );
    }

    @Bean
    public ConsumerFactory<String, InventoryReleaseCommand>
    inventoryOrchestrationReleaseConsumerFactory() {

        JacksonJsonDeserializer<InventoryReleaseCommand> deserializer =
                new JacksonJsonDeserializer<>(
                        InventoryReleaseCommand.class
                );

        deserializer.addTrustedPackages(
                "com.vikas.orderflow.inventoryservice.event"
        );

        deserializer.setUseTypeHeaders(false);

        return new DefaultKafkaConsumerFactory<>(
                consumerProperties("inventory-orchestration-release-group"),
                new StringDeserializer(),
                deserializer
        );
    }

    @Bean(name = "inventoryOrchestrationReserveListenerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, InventoryReserveCommand>
    inventoryOrchestrationReserveListenerFactory(
            CommonErrorHandler errorHandler
    ) {

        var factory =
                new ConcurrentKafkaListenerContainerFactory<String, InventoryReserveCommand>();

        factory.setConsumerFactory(
                inventoryOrchestrationReserveConsumerFactory()
        );

        factory.setCommonErrorHandler(errorHandler);

        return factory;
    }

    @Bean(name = "inventoryOrchestrationReleaseListenerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, InventoryReleaseCommand>
    inventoryOrchestrationReleaseListenerFactory(
            CommonErrorHandler errorHandler
    ) {

        var factory =
                new ConcurrentKafkaListenerContainerFactory<String, InventoryReleaseCommand>();

        factory.setConsumerFactory(
                inventoryOrchestrationReleaseConsumerFactory()
        );

        factory.setCommonErrorHandler(errorHandler);

        return factory;
    }
}
