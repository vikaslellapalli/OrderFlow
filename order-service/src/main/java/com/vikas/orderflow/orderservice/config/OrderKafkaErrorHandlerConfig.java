
package com.vikas.orderflow.orderservice.config;

import org.apache.kafka.common.TopicPartition;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class OrderKafkaErrorHandlerConfig {

    @Bean
    public CommonErrorHandler orderKafkaErrorHandler(
            @Qualifier("jsonKafkaTemplate")
            KafkaTemplate<String, Object> kafkaTemplate
    ) {

        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(
                        kafkaTemplate,
                        (record, exception) -> {

                            String dltTopic = switch (record.topic()) {

                                case "inventory.reserved" ->
                                        "order.inventory.reserved.DLT";

                                case "inventory.rejected" ->
                                        "order.inventory.rejected.DLT";

                                case "payment.completed" ->
                                        "order.payment.completed.DLT";

                                case "payment.failed" ->
                                        "order.payment.failed.DLT";

                                case "inventory.release.completed" ->
                                        "order.inventory.release.completed.DLT";

                                case "inventory.cancellation.completed" ->
                                        "order.inventory.cancellation.completed.DLT";

                                case "orchestration.inventory.result" ->
                                        "order.orchestration.inventory.result.DLT";

                                case "orchestration.payment.result" ->
                                        "order.orchestration.payment.result.DLT";

                                case "orchestration.inventory.release.result" ->
                                        "order.orchestration.inventory.release.result.DLT";

                                default ->
                                        record.topic() + ".order.DLT";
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
