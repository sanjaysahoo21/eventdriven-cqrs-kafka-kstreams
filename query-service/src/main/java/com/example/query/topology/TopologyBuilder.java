package com.example.query.topology;

import com.example.query.dto.EnrichedItem;
import com.example.query.dto.OrderCreatedEvent;
import com.example.query.dto.OrderItem;
import com.example.query.dto.ProductCreatedEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.WindowStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.serializer.JsonSerde;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

@Configuration
public class TopologyBuilder {
    private static final Logger log = LoggerFactory.getLogger(TopologyBuilder.class);

    public static final String PRODUCT_SALES_STORE = "product-sales-store";
    public static final String CATEGORY_REVENUE_STORE = "category-revenue-store";
    public static final String HOURLY_SALES_STORE = "hourly-sales-store";
    public static final String ENRICHED_ORDER_ITEMS_TOPIC = "enriched-order-items";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String productEventsTopic;
    private final String orderEventsTopic;

    /**
     * Single constructor with @Value injection — removes ambiguity and prevents
     * accidental use of hardcoded defaults in a Spring context.
     */
    public TopologyBuilder(
            @Value("${app.kafka.topics.product-events:product-events}") String productEventsTopic,
            @Value("${app.kafka.topics.order-events:order-events}") String orderEventsTopic) {
        this.productEventsTopic = productEventsTopic;
        this.orderEventsTopic = orderEventsTopic;
    }

    @Bean
    public KStream<String, OrderCreatedEvent> orderStream(StreamsBuilder builder) {
        return build(builder);
    }

    /**
     * Builds the full Kafka Streams topology:
     * 1. Builds a KTable of products from product-events.
     * 2. Streams order-events (CREATED only), flattens items, joins with product KTable.
     * 3. Aggregates product-level sales into product-sales-store.
     * 4. Aggregates category-level revenue into category-revenue-store.
     * 5. Aggregates hourly total sales (1-hour tumbling window, 10-min grace) into hourly-sales-store.
     */
    public KStream<String, OrderCreatedEvent> build(StreamsBuilder builder) {
        JsonSerde<ProductCreatedEvent> productSerde = new JsonSerde<>(ProductCreatedEvent.class);
        JsonSerde<EnrichedItem> enrichedSerde = new JsonSerde<>(EnrichedItem.class);

        // Build product lookup KTable keyed by product ID (string)
        KTable<String, ProductCreatedEvent> products = builder
                .stream(productEventsTopic, Consumed.with(Serdes.String(), Serdes.String()))
                .mapValues(TopologyBuilder::parseProductCreated)
                .filter((key, product) -> product != null)
                .toTable(Materialized.<String, ProductCreatedEvent, KeyValueStore<Bytes, byte[]>>as("products-store")
                        .withKeySerde(Serdes.String())
                        .withValueSerde(productSerde));

        // Stream only OrderCreated events
        KStream<String, OrderCreatedEvent> orders = builder
                .stream(orderEventsTopic, Consumed.with(Serdes.String(), Serdes.String()))
                .mapValues(TopologyBuilder::parseOrderCreated)
                .filter((key, order) -> order != null && "CREATED".equals(order.getStatus()));

        // Flatten order items and re-key by productId for joining
        KStream<String, EnrichedItem> enriched = orders.flatMap((key, order) -> {
            List<KeyValue<String, OrderItem>> items = new ArrayList<>();
            if (order.getItems() != null) {
                for (OrderItem item : order.getItems()) {
                    items.add(KeyValue.pair(item.getProductId().toString(), item));
                }
            }
            return items;
        }).leftJoin(products, (item, product) -> new EnrichedItem(
                item.getProductId(),
                item.getQuantity(),
                item.getPrice(),
                product == null ? "UNKNOWN" : product.getCategory()),
                Joined.with(Serdes.String(), new JsonSerde<>(OrderItem.class), productSerde));

        // Publish enriched items to intermediate topic for observability / downstream use
        enriched.to(ENRICHED_ORDER_ITEMS_TOPIC, Produced.with(Serdes.String(), enrichedSerde));

        // Aggregate total sales per product
        KStream<String, Double> productSales = enriched
                .map((key, item) -> KeyValue.pair(item.getProductId().toString(), item.totalValue()));

        productSales.groupByKey(Grouped.with(Serdes.String(), Serdes.Double()))
                .reduce(Double::sum, Materialized.<String, Double, KeyValueStore<Bytes, byte[]>>as(PRODUCT_SALES_STORE)
                        .withKeySerde(Serdes.String())
                        .withValueSerde(Serdes.Double()));

        // Aggregate total revenue per category
        enriched.map((key, item) -> KeyValue.pair(item.getCategory(), item.totalValue()))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.Double()))
                .reduce(Double::sum, Materialized.<String, Double, KeyValueStore<Bytes, byte[]>>as(CATEGORY_REVENUE_STORE)
                        .withKeySerde(Serdes.String())
                        .withValueSerde(Serdes.Double()));

        // Aggregate hourly sales using a 1-hour tumbling window with 10-minute grace period for late events
        productSales.map((key, total) -> KeyValue.pair("ALL", total))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.Double()))
                .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofHours(1), Duration.ofMinutes(10)))
                .reduce(Double::sum, Materialized.<String, Double, WindowStore<Bytes, byte[]>>as(HOURLY_SALES_STORE)
                        .withKeySerde(Serdes.String())
                        .withValueSerde(Serdes.Double()));

        return orders;
    }

    private static ProductCreatedEvent parseProductCreated(String value) {
        return parsePayload(value, "ProductCreated", ProductCreatedEvent.class);
    }

    private static OrderCreatedEvent parseOrderCreated(String value) {
        return parsePayload(value, "OrderCreated", OrderCreatedEvent.class);
    }

    /**
     * Safely parses an event payload from a JSON envelope.
     * Returns null (filtered downstream) if the event type does not match or parsing fails.
     * Malformed messages are logged as WARN (poison pills) and filtered here;
     * for a full DLQ implementation, redirect to a dead-letter topic instead.
     */
    private static <T> T parsePayload(String value, String expectedType, Class<T> payloadClass) {
        try {
            JsonNode root = MAPPER.readTree(value);
            String actualType = root.path("eventType").asText();
            JsonNode payload = root.path("payload");
            if (!expectedType.equals(actualType) || payload.isMissingNode()) {
                // Not the expected event type — silently skip (normal for mixed-type topics)
                return null;
            }
            return MAPPER.treeToValue(payload, payloadClass);
        } catch (Exception ex) {
            // Poison pill: log key details for observability, never expose internal state to clients
            log.warn("[TopologyBuilder] Dropping malformed {} event — failed to parse payload. Cause: {}",
                    expectedType, ex.getClass().getSimpleName());
            return null;
        }
    }
}
