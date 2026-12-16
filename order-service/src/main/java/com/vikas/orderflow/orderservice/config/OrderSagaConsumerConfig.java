
package com.vikas.orderflow.orderservice.config;

import com.vikas.orderflow.orderservice.event.OrchestratorInventoryResult;
import com.vikas.orderflow.orderservice.event.OrchestratorPaymentResult;
import com.vikas.orderflow.orderservice.event.OrchestratorInventoryReleaseResult;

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
public class OrderSagaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    private Map<String, Object> consumerProperties() {

        Map<String, Object> properties = new HashMap<>();

        properties.put(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                bootstrapServers
        );

        properties.put(
                ConsumerConfig.GROUP_ID_CONFIG,
                "order-saga-orchestrator-group"
        );

        properties.put(
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                "earliest"
        );

        return properties;
    }

    private <T> ConsumerFactory<String, T> createConsumerFactory(
            Class<T> eventClass
    ) {

        JacksonJsonDeserializer<T> deserializer =
                new JacksonJsonDeserializer<>(eventClass);

        deserializer.addTrustedPackages(
                "com.vikas.orderflow.orderservice.event"
        );

        deserializer.setUseTypeHeaders(false);

        return new DefaultKafkaConsumerFactory<>(
                consumerProperties(),
                new StringDeserializer(),
                deserializer
        );
    }

    @Bean(name = "sagaInventoryResultListenerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, OrchestratorInventoryResult>
    sagaInventoryResultListenerFactory(
            CommonErrorHandler orderKafkaErrorHandler
    ) {

        var factory =
                new ConcurrentKafkaListenerContainerFactory<String, OrchestratorInventoryResult>();

        factory.setConsumerFactory(
                createConsumerFactory(OrchestratorInventoryResult.class)
        );

        factory.setCommonErrorHandler(orderKafkaErrorHandler);

        return factory;
    }

    @Bean(name = "sagaPaymentResultListenerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, OrchestratorPaymentResult>
    sagaPaymentResultListenerFactory(
            CommonErrorHandler orderKafkaErrorHandler
    ) {

        var factory =
                new ConcurrentKafkaListenerContainerFactory<String, OrchestratorPaymentResult>();

        factory.setConsumerFactory(
                createConsumerFactory(OrchestratorPaymentResult.class)
        );

        factory.setCommonErrorHandler(orderKafkaErrorHandler);

        return factory;
    }

    @Bean(name = "sagaReleaseResultListenerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, OrchestratorInventoryReleaseResult>
    sagaReleaseResultListenerFactory(
            CommonErrorHandler orderKafkaErrorHandler
    ) {

        var factory =
                new ConcurrentKafkaListenerContainerFactory<String, OrchestratorInventoryReleaseResult>();

        factory.setConsumerFactory(
                createConsumerFactory(OrchestratorInventoryReleaseResult.class)
        );

        factory.setCommonErrorHandler(orderKafkaErrorHandler);

        return factory;
    }
}
