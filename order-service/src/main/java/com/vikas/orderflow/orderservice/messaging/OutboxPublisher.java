
package com.vikas.orderflow.orderservice.messaging;

import com.vikas.orderflow.orderservice.entity.OutboxEvent;
import com.vikas.orderflow.orderservice.repository.OutboxEventRepository;
import com.vikas.orderflow.orderservice.service.OutboxEventSerializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
public class OutboxPublisher {

    private static final String AVRO_ORDER_CREATED_TOPIC =
            "order.created.avro";

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, Object> jsonKafkaTemplate;
    private final KafkaTemplate<String, Object> avroKafkaTemplate;
    private final OutboxEventSerializer eventSerializer;

    public OutboxPublisher(
            OutboxEventRepository outboxEventRepository,
            @Qualifier("jsonKafkaTemplate")
            KafkaTemplate<String, Object> jsonKafkaTemplate,
            @Qualifier("avroKafkaTemplate")
            KafkaTemplate<String, Object> avroKafkaTemplate,
            OutboxEventSerializer eventSerializer
    ) {
        this.outboxEventRepository = outboxEventRepository;
        this.jsonKafkaTemplate = jsonKafkaTemplate;
        this.avroKafkaTemplate = avroKafkaTemplate;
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
            String messageKey =
                    outboxEvent.getAggregateId().toString();

            // Publish the existing JSON event.
            Object jsonEvent = eventSerializer.deserialize(
                    outboxEvent.getEventType(),
                    outboxEvent.getPayload()
            );

            jsonKafkaTemplate.send(
                    outboxEvent.getTopic(),
                    messageKey,
                    jsonEvent
            ).get(10, TimeUnit.SECONDS);

            // Additionally publish ORDER_CREATED as Avro.
            if ("ORDER_CREATED".equals(outboxEvent.getEventType())) {

                com.vikas.orderflow.avro.OrderCreatedEvent avroEvent =
                        eventSerializer.deserializeAvroOrderCreated(
                                outboxEvent.getPayload()
                        );

                avroKafkaTemplate.send(
                        AVRO_ORDER_CREATED_TOPIC,
                        messageKey,
                        avroEvent
                ).get(10, TimeUnit.SECONDS);
            }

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
