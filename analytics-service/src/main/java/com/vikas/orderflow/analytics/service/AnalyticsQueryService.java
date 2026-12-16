
package com.vikas.orderflow.analytics.service;

import com.vikas.orderflow.analytics.model.CustomerOrderSummary;
import com.vikas.orderflow.analytics.model.ProductOrderSummary;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.KeyValueIterator;

import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

@Service
public class AnalyticsQueryService {

    private static final String CUSTOMER_STORE =
            "customer-order-summary-store";

    private static final String PRODUCT_STORE =
            "product-order-summary-store";

    private final StreamsBuilderFactoryBean streamsBuilderFactoryBean;

    public AnalyticsQueryService(
            StreamsBuilderFactoryBean streamsBuilderFactoryBean) {

        this.streamsBuilderFactoryBean = streamsBuilderFactoryBean;
    }

    public Optional<CustomerOrderSummary> getCustomerAnalytics(
            String customerId) {

        ReadOnlyKeyValueStore<String, CustomerOrderSummary> store =
                getCustomerStore();

        return Optional.ofNullable(store.get(customerId));
    }

    public Optional<ProductOrderSummary> getProductAnalytics(
            String productId) {

        ReadOnlyKeyValueStore<String, ProductOrderSummary> store =
                getProductStore();

        return Optional.ofNullable(store.get(productId));
    }

    public List<CustomerOrderSummary> getAllCustomerAnalytics() {

        ReadOnlyKeyValueStore<String, CustomerOrderSummary> store =
                getCustomerStore();

        List<CustomerOrderSummary> results = new ArrayList<>();

        try (KeyValueIterator<String, CustomerOrderSummary> iterator =
                     store.all()) {

            while (iterator.hasNext()) {
                results.add(iterator.next().value);
            }
        }

        return results;
    }

    public List<ProductOrderSummary> getAllProductAnalytics() {

        ReadOnlyKeyValueStore<String, ProductOrderSummary> store =
                getProductStore();

        List<ProductOrderSummary> results = new ArrayList<>();

        try (KeyValueIterator<String, ProductOrderSummary> iterator =
                     store.all()) {

            while (iterator.hasNext()) {
                results.add(iterator.next().value);
            }
        }

        return results;
    }

    private ReadOnlyKeyValueStore<String, CustomerOrderSummary>
    getCustomerStore() {

        return getKafkaStreams().store(
                StoreQueryParameters.fromNameAndType(
                        CUSTOMER_STORE,
                        QueryableStoreTypes.keyValueStore()
                )
        );
    }

    private ReadOnlyKeyValueStore<String, ProductOrderSummary>
    getProductStore() {

        return getKafkaStreams().store(
                StoreQueryParameters.fromNameAndType(
                        PRODUCT_STORE,
                        QueryableStoreTypes.keyValueStore()
                )
        );
    }

    private KafkaStreams getKafkaStreams() {

        KafkaStreams kafkaStreams =
                streamsBuilderFactoryBean.getKafkaStreams();

        if (kafkaStreams == null) {
            throw new IllegalStateException(
                    "Kafka Streams application is not running"
            );
        }

        return kafkaStreams;
    }
}
