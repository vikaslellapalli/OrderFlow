package com.vikas.orderflow.paymentservice.config;

import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class PaymentKafkaErrorHandlerConfig {

    @Bean
    public CommonErrorHandler paymentKafkaErrorHandler(
            KafkaTemplate<String, Object> kafkaTemplate
    ) {
        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(
                        kafkaTemplate,
                        (record, exception) -> {
                            String dltTopic = switch (record.topic()) {
                                case "inventory.reserved" ->
                                        "payment.inventory.reserved.DLT";

                                case "orchestration.payment.process" ->
                                        "payment.orchestration.payment.process.DLT";

                                default ->
                                        record.topic() + ".payment.DLT";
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