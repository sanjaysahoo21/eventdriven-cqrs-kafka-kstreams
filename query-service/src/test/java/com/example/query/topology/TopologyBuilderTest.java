package com.example.query.topology;

import com.example.query.dto.EnrichedItem;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

class TopologyBuilderTest {

    @Test
    void aggregatesProductCategoryAndHourlySalesFromCreatedOrders() {
        StreamsBuilder streamsBuilder = new StreamsBuilder();
        // Use explicit topic names matching the test input topics below
        new TopologyBuilder("product-events", "order-events").build(streamsBuilder);

        Properties props = new Properties();
        props.put("application.id", "topology-test");
        props.put("bootstrap.servers", "dummy:9092");
        props.put("default.key.serde", Serdes.String().getClass().getName());
        props.put("default.value.serde", Serdes.String().getClass().getName());
        props.put("processing.guarantee", "exactly_once_v2");

        try (TopologyTestDriver driver = new TopologyTestDriver(streamsBuilder.build(), props)) {
            TestInputTopic<String, String> products = driver.createInputTopic(
                    "product-events",
                    new StringSerializer(),
                    new StringSerializer());
            TestInputTopic<String, String> orders = driver.createInputTopic(
                    "order-events",
                    new StringSerializer(),
                    new StringSerializer(),
                    Instant.parse("2026-05-29T10:15:00Z"),
                    java.time.Duration.ZERO);
            TestOutputTopic<String, String> enriched = driver.createOutputTopic(
                    TopologyBuilder.ENRICHED_ORDER_ITEMS_TOPIC,
                    Serdes.String().deserializer(),
                    Serdes.String().deserializer());

            products.pipeInput("1", """
                    {"eventType":"ProductCreated","payload":{"id":1,"name":"Mouse","category":"Accessories","price":20.00}}
                    """);
            orders.pipeInput("100", """
                    {"eventType":"OrderCreated","payload":{"id":100,"customerId":9,"status":"CREATED","items":[{"productId":1,"quantity":2,"price":20.00}]}}
                    """);
            orders.pipeInput("101", """
                    {"eventType":"OrderCreated","payload":{"id":101,"customerId":9,"status":"CREATED","items":[{"productId":1,"quantity":1,"price":20.00}]}}
                    """);
            // OrderUpdated events should be filtered out (only CREATED orders are aggregated)
            orders.pipeInput("102", """
                    {"eventType":"OrderUpdated","payload":{"orderId":100,"newStatus":"PAID"}}
                    """);

            KeyValueStore<String, Double> productSales = driver.getKeyValueStore(TopologyBuilder.PRODUCT_SALES_STORE);
            KeyValueStore<String, Double> categoryRevenue = driver.getKeyValueStore(TopologyBuilder.CATEGORY_REVENUE_STORE);
            ReadOnlyWindowStore<String, Double> hourlySales = driver.getWindowStore(TopologyBuilder.HOURLY_SALES_STORE);

            // 2 * 20.00 + 1 * 20.00 = 60.0
            assertThat(productSales.get("1")).isEqualTo(60.0);
            assertThat(categoryRevenue.get("Accessories")).isEqualTo(60.0);
            // Two orders produce two enriched items
            assertThat(enriched.readValuesToList()).hasSize(2);

            // Verify hourly window — both orders fall within the 10:00–11:00 UTC window
            try (WindowStoreIterator<Double> windows = hourlySales.fetch(
                    "ALL",
                    Instant.parse("2026-05-29T10:00:00Z"),
                    Instant.parse("2026-05-29T11:00:00Z"))) {
                assertThat(windows.hasNext()).isTrue();
                assertThat(windows.next().value).isEqualTo(60.0);
                assertThat(windows.hasNext()).isFalse();
            }
        }
    }
}
