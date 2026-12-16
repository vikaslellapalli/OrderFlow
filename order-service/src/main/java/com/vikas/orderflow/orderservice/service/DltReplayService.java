
package com.vikas.orderflow.orderservice.service;

import com.vikas.orderflow.orderservice.dto.DltReplayRequest;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.Set;
import java.util.concurrent.TimeUnit;

@Service
public class DltReplayService {

    private static final Set<String> ALLOWED_TOPICS = Set.of(
            "inventory.reserved",
            "inventory.rejected",
            "payment.completed",
            "payment.failed",
            "inventory.release.completed",
            "inventory.cancellation.completed"
    );

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public DltReplayService(
            @Qualifier("jsonKafkaTemplate")
            KafkaTemplate<String, Object> kafkaTemplate
    ) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void replay(DltReplayRequest request) throws Exception {

        if (!ALLOWED_TOPICS.contains(request.targetTopic())) {
            throw new IllegalArgumentException(
                    "Replay is not allowed for topic: "
                            + request.targetTopic()
            );
        }

        kafkaTemplate.send(
                request.targetTopic(),
                request.messageKey(),
                request.payload()
        ).get(10, TimeUnit.SECONDS);
    }
}
