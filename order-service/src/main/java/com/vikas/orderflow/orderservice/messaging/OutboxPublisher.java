package com.vikas.orderflow.orderservice.messaging;

import com.vikas.orderflow.orderservice.entity.OutboxEvent;
import com.vikas.orderflow.orderservice.repository.OutboxEventRepository;
import com.vikas.orderflow.orderservice.service.OutboxEventSerializer;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
public class OutboxPublisher {

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final OutboxEventSerializer eventSerializer;

    public OutboxPublisher(
            OutboxEventRepository outboxEventRepository,
            KafkaTemplate<String, Object> kafkaTemplate,
            OutboxEventSerializer eventSerializer
    ) {
        this.outboxEventRepository = outboxEventRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.eventSerializer = eventSerializer;
    }

    @Scheduled(fixedDelay = 1000)
    public void publishPendingEvents() {

        List<OutboxEvent> pendingEvents =
                outboxEventRepository
                        .findTop100ByStatusOrderByCreatedAtAsc("PENDING");

        for (OutboxEvent outboxEvent : pendingEvents) {
            publishSingleEvent(outboxEvent);
        }
    }

    @Transactional
    public void publishSingleEvent(OutboxEvent outboxEvent) {

        try {
            Object event = eventSerializer.deserialize(
                    outboxEvent.getEventType(),
                    outboxEvent.getPayload()
            );

            kafkaTemplate.send(
                    outboxEvent.getTopic(),
                    outboxEvent.getAggregateId().toString(),
                    event
            ).get(10, TimeUnit.SECONDS);

            outboxEvent.setStatus("PUBLISHED");
            outboxEvent.setPublishedAt(LocalDateTime.now());
            outboxEvent.setLastError(null);

            outboxEventRepository.save(outboxEvent);

            System.out.println(
                    "Outbox event published: " + outboxEvent.getId()
            );

        } catch (Exception exception) {

            outboxEvent.setRetryCount(
                    outboxEvent.getRetryCount() + 1
            );

            String errorMessage = exception.getMessage();

            if (errorMessage != null && errorMessage.length() > 2000) {
                errorMessage = errorMessage.substring(0, 2000);
            }

            outboxEvent.setLastError(errorMessage);

            outboxEventRepository.save(outboxEvent);

            System.err.println(
                    "Outbox publishing failed. Event ID: "
                            + outboxEvent.getId()
                            + ", Retry count: "
                            + outboxEvent.getRetryCount()
            );
        }
    }
}