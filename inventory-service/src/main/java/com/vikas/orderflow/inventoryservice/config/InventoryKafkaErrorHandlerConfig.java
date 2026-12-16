
package com.vikas.orderflow.inventoryservice.config;

import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class InventoryKafkaErrorHandlerConfig {

    @Bean
    public CommonErrorHandler kafkaErrorHandler(
            KafkaTemplate<Object, Object> kafkaTemplate
    ) {

        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(
                        kafkaTemplate,
                        (record, exception) -> {

                            String dltTopic = switch (record.topic()) {

                                case "order.created" ->
                                        "inventory.order.created.DLT";

                                case "order.cancelled" ->
                                        "inventory.order.cancelled.DLT";

                                case "inventory.release.requested" ->
                                        "inventory.release.requested.DLT";

                                case "orchestration.inventory.reserve" ->
                                        "inventory.orchestration.inventory.reserve.DLT";

                                case "orchestration.inventory.release" ->
                                        "inventory.orchestration.inventory.release.DLT";

                                default ->
                                        record.topic() + ".inventory.DLT";
                            };

                            return new TopicPartition(
                                    dltTopic,
                                    record.partition()
                            );
                        }
                );

        return new DefaultErrorHandler(
                recoverer,
                new FixedBackOff(1000L, 3L)
        );
    }
}
