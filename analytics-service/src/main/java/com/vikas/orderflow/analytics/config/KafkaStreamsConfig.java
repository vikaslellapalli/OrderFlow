
package com.vikas.orderflow.analytics.config;

import com.vikas.orderflow.analytics.model.CustomerOrderSummary;
import com.vikas.orderflow.analytics.model.OrderAnalyticsEvent;
import com.vikas.orderflow.analytics.model.ProductOrderSummary;

import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.KeyValueStore;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

import tools.jackson.databind.ObjectMapper;

@Configuration
@EnableKafkaStreams
public class KafkaStreamsConfig {

    private static final String INPUT_TOPIC = "order.created";

    private static final String CUSTOMER_OUTPUT_TOPIC =
            "customer.order.analytics";

    private static final String PRODUCT_OUTPUT_TOPIC =
            "product.order.analytics";

    private static final String CUSTOMER_STORE =
            "customer-order-summary-store";

    private static final String PRODUCT_STORE =
            "product-order-summary-store";

    private final ObjectMapper objectMapper;

    public KafkaStreamsConfig(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Bean
    public KStream<String, OrderAnalyticsEvent> orderAnalyticsStream(
            StreamsBuilder builder) {

        Serde<OrderAnalyticsEvent> orderSerde =
                jsonSerde(OrderAnalyticsEvent.class);

        Serde<CustomerOrderSummary> customerSerde =
                jsonSerde(CustomerOrderSummary.class);

        Serde<ProductOrderSummary> productSerde =
                jsonSerde(ProductOrderSummary.class);

        KStream<String, OrderAnalyticsEvent> orders =
                builder.stream(
                                INPUT_TOPIC,
                                Consumed.with(
                                        Serdes.String(),
                                        Serdes.String()
                                )
                        )
                        .mapValues(this::deserializeOrder)
                        .filter((key, event) ->
                                event != null
                                        && event.orderId() != null
                                        && event.customerId() != null
                                        && !event.customerId().isBlank()
                                        && event.productId() != null
                                        && !event.productId().isBlank()
                                        && event.quantity() != null
                                        && event.quantity() > 0
                                        && event.totalAmount() != null
                                        && event.totalAmount().signum() > 0
                        );

        // Customer-level aggregation
        orders
                .groupBy(
                        (orderId, event) -> event.customerId(),
                        Grouped.with(
                                Serdes.String(),
                                orderSerde
                        )
                )
                .aggregate(
                        CustomerOrderSummary::empty,
                        (customerId, event, summary) ->
                                summary.add(event),
                        Materialized
                                .<String, CustomerOrderSummary,
                                        KeyValueStore<Bytes, byte[]>>
                                        as(CUSTOMER_STORE)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(customerSerde)
                )
                .toStream()
                .to(
                        CUSTOMER_OUTPUT_TOPIC,
                        Produced.with(
                                Serdes.String(),
                                customerSerde
                        )
                );

        // Product-level aggregation
        orders
                .groupBy(
                        (orderId, event) -> event.productId(),
                        Grouped.with(
                                Serdes.String(),
                                orderSerde
                        )
                )
                .aggregate(
                        ProductOrderSummary::empty,
                        (productId, event, summary) ->
                                summary.add(event),
                        Materialized
                                .<String, ProductOrderSummary,
                                        KeyValueStore<Bytes, byte[]>>
                                        as(PRODUCT_STORE)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(productSerde)
                )
                .toStream()
                .to(
                        PRODUCT_OUTPUT_TOPIC,
                        Produced.with(
                                Serdes.String(),
                                productSerde
                        )
                );

        return orders;
    }

    private OrderAnalyticsEvent deserializeOrder(String value) {
        try {
            return objectMapper.readValue(
                    value,
                    OrderAnalyticsEvent.class
            );
        } catch (Exception exception) {
            throw new IllegalArgumentException(
                    "Unable to deserialize order event: " + value,
                    exception
            );
        }
    }

    private <T> Serde<T> jsonSerde(Class<T> targetType) {

        return Serdes.serdeFrom(

                (topic, data) -> {
                    try {
                        return objectMapper.writeValueAsBytes(data);
                    } catch (Exception exception) {
                        throw new IllegalArgumentException(
                                "Unable to serialize event",
                                exception
                        );
                    }
                },

                (topic, bytes) -> {
                    if (bytes == null) {
                        return null;
                    }

                    try {
                        return objectMapper.readValue(
                                bytes,
                                targetType
                        );
                    } catch (Exception exception) {
                        throw new IllegalArgumentException(
                                "Unable to deserialize event",
                                exception
                        );
                    }
                }
        );
    }
}
