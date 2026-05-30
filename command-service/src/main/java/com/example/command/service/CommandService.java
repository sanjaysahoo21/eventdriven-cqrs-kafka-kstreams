package com.example.command.service;

import com.example.command.domain.Order;
import com.example.command.domain.Product;
import com.example.command.event.*;
import com.example.command.repository.OrderRepository;
import com.example.command.repository.ProductRepository;
import jakarta.persistence.EntityNotFoundException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class CommandService {
    private final ProductRepository productRepository;
    private final OrderRepository orderRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String productEventsTopic;
    private final String orderEventsTopic;

    public CommandService(ProductRepository productRepository,
                          OrderRepository orderRepository,
                          KafkaTemplate<String, Object> kafkaTemplate,
                          @Value("${app.kafka.topics.product-events:product-events}") String productEventsTopic,
                          @Value("${app.kafka.topics.order-events:order-events}") String orderEventsTopic) {
        this.productRepository = productRepository;
        this.orderRepository = orderRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.productEventsTopic = productEventsTopic;
        this.orderEventsTopic = orderEventsTopic;
    }

    @Transactional
    public Product createProduct(Product product) {
        Product saved = productRepository.save(product);
        ProductCreatedEvent event = new ProductCreatedEvent(saved.getId(), saved.getName(), saved.getCategory(), saved.getPrice());
        kafkaTemplate.send(productEventsTopic, saved.getId().toString(), new EventWrapper<>("ProductCreated", event));
        return saved;
    }

    @Transactional
    public Order createOrder(Order order) {
        order.setStatus("CREATED");
        Order saved = orderRepository.save(order);
        OrderCreatedEvent event = new OrderCreatedEvent(saved.getId(), saved.getCustomerId(), saved.getStatus(), saved.getItems());
        kafkaTemplate.send(orderEventsTopic, saved.getId().toString(), new EventWrapper<>("OrderCreated", event));
        return saved;
    }

    @Transactional
    public Order updateOrderStatus(Long orderId, String status) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new EntityNotFoundException("Order not found: " + orderId));
        order.setStatus(status);
        Order saved = orderRepository.save(order);
        OrderUpdatedEvent event = new OrderUpdatedEvent(saved.getId(), status);
        kafkaTemplate.send(orderEventsTopic, saved.getId().toString(), new EventWrapper<>("OrderUpdated", event));
        return saved;
    }
}
