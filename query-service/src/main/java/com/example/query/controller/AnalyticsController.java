package com.example.query.controller;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.state.WindowStoreIterator;
import com.example.query.topology.TopologyBuilder;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/analytics")
public class AnalyticsController {

    private final StreamsBuilderFactoryBean streamsFactory;

    // Constructor injection instead of @Autowired field injection — safer and testable
    public AnalyticsController(StreamsBuilderFactoryBean streamsFactory) {
        this.streamsFactory = streamsFactory;
    }

    private KafkaStreams streams() {
        KafkaStreams streams = streamsFactory.getKafkaStreams();
        if (streams == null) {
            throw new IllegalStateException("Kafka Streams is not yet running");
        }
        return streams;
    }

    @GetMapping("/products/{productId}/sales")
    public Map<String, Object> productSales(@PathVariable String productId) {
        long pid;
        try {
            pid = Long.parseLong(productId);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("productId must be a numeric value");
        }
        ReadOnlyKeyValueStore<String, Double> store = streams().store(
                StoreQueryParameters.fromNameAndType(TopologyBuilder.PRODUCT_SALES_STORE, QueryableStoreTypes.keyValueStore()));
        Double val = store.get(productId);
        if (val == null) val = 0.0;
        Map<String, Object> resp = new HashMap<>();
        resp.put("productId", pid);
        resp.put("totalSales", val);
        return resp;
    }

    @GetMapping("/categories/{categoryName}/revenue")
    public Map<String, Object> categoryRevenue(@PathVariable String categoryName) {
        ReadOnlyKeyValueStore<String, Double> store = streams().store(
                StoreQueryParameters.fromNameAndType(TopologyBuilder.CATEGORY_REVENUE_STORE, QueryableStoreTypes.keyValueStore()));
        Double val = store.get(categoryName);
        if (val == null) val = 0.0;
        Map<String, Object> resp = new HashMap<>();
        resp.put("category", categoryName);
        resp.put("totalRevenue", val);
        return resp;
    }

    @GetMapping("/hourly-sales")
    public List<Map<String, Object>> hourlySales(@RequestParam String start, @RequestParam String end) {
        Instant s, e;
        try {
            s = Instant.parse(start);
            e = Instant.parse(end);
        } catch (DateTimeParseException ex) {
            throw new IllegalArgumentException("Invalid timestamp format. Use ISO 8601, e.g. 2026-01-01T00:00:00Z");
        }
        ReadOnlyWindowStore<String, Double> windowStore = streams().store(
                StoreQueryParameters.fromNameAndType(TopologyBuilder.HOURLY_SALES_STORE, QueryableStoreTypes.windowStore()));

        List<Map<String, Object>> out = new ArrayList<>();
        // Use try-with-resources to guarantee the iterator is always closed (prevents resource leak)
        try (WindowStoreIterator<Double> it = windowStore.fetch("ALL", s, e)) {
            while (it.hasNext()) {
                KeyValue<Long, Double> kv = it.next();
                long ts = kv.key;
                double value = kv.value;
                Map<String, Object> m = new HashMap<>();
                m.put("windowStart", Instant.ofEpochMilli(ts).atOffset(ZoneOffset.UTC).toString());
                m.put("windowEnd", Instant.ofEpochMilli(ts + 3_600_000L).atOffset(ZoneOffset.UTC).toString());
                m.put("totalSales", value);
                out.add(m);
            }
        }
        return out;
    }

    @GetMapping("/topology")
    public String topology() {
        Topology t = streamsFactory.getTopology();
        return t.describe().toString();
    }
}
