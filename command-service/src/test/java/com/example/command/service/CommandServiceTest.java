package com.example.command.service;

import com.example.command.domain.Order;
import com.example.command.domain.OrderItem;
import com.example.command.domain.Product;
import com.example.command.event.EventWrapper;
import com.example.command.event.OrderCreatedEvent;
import com.example.command.event.OrderUpdatedEvent;
import com.example.command.event.ProductCreatedEvent;
import com.example.command.repository.OrderRepository;
import com.example.command.repository.ProductRepository;
import jakarta.persistence.EntityNotFoundException;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CommandServiceTest {

    private final ProductRepository productRepository = mock(ProductRepository.class);
    private final OrderRepository orderRepository = mock(OrderRepository.class);
    private final KafkaTemplate<String, Object> kafkaTemplate = mock(KafkaTemplate.class);
    private final CommandService service = new CommandService(
            productRepository,
            orderRepository,
            kafkaTemplate,
            "product-events",
            "order-events");

    @Test
    void createProductSavesProductAndPublishesEvent() {
        Product input = product(null, "Laptop", "Electronics", "999.99");
        Product saved = product(7L, "Laptop", "Electronics", "999.99");
        when(productRepository.save(input)).thenReturn(saved);

        Product result = service.createProduct(input);

        assertThat(result.getId()).isEqualTo(7L);
        verify(kafkaTemplate).send(eq("product-events"), eq("7"), org.mockito.ArgumentMatchers.argThat(value -> {
            EventWrapper<?> wrapper = (EventWrapper<?>) value;
            ProductCreatedEvent event = (ProductCreatedEvent) wrapper.getPayload();
            return "ProductCreated".equals(wrapper.getEventType())
                    && event.id().equals(7L)
                    && event.category().equals("Electronics");
        }));
    }

    @Test
    void createOrderDefaultsStatusAndPublishesEvent() {
        Order input = order(null, 42L, null);
        Order saved = order(11L, 42L, "CREATED");
        when(orderRepository.save(input)).thenReturn(saved);

        Order result = service.createOrder(input);

        assertThat(input.getStatus()).isEqualTo("CREATED");
        assertThat(result.getId()).isEqualTo(11L);
        verify(kafkaTemplate).send(eq("order-events"), eq("11"), org.mockito.ArgumentMatchers.argThat(value -> {
            EventWrapper<?> wrapper = (EventWrapper<?>) value;
            OrderCreatedEvent event = (OrderCreatedEvent) wrapper.getPayload();
            return "OrderCreated".equals(wrapper.getEventType())
                    && event.id().equals(11L)
                    && event.status().equals("CREATED");
        }));
    }

    @Test
    void updateOrderStatusPersistsAndPublishesEvent() {
        Order existing = order(5L, 77L, "CREATED");
        when(orderRepository.findById(5L)).thenReturn(Optional.of(existing));
        when(orderRepository.save(existing)).thenReturn(existing);

        Order result = service.updateOrderStatus(5L, "PAID");

        assertThat(result.getStatus()).isEqualTo("PAID");
        verify(kafkaTemplate).send(eq("order-events"), eq("5"), org.mockito.ArgumentMatchers.argThat(value -> {
            EventWrapper<?> wrapper = (EventWrapper<?>) value;
            OrderUpdatedEvent event = (OrderUpdatedEvent) wrapper.getPayload();
            return "OrderUpdated".equals(wrapper.getEventType())
                    && event.orderId().equals(5L)
                    && event.newStatus().equals("PAID");
        }));
    }

    @Test
    void updateOrderStatusThrowsEntityNotFoundForMissingOrder() {
        when(orderRepository.findById(999L)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.updateOrderStatus(999L, "PAID"))
                .isInstanceOf(EntityNotFoundException.class)
                .hasMessageContaining("999");
    }

    private static Product product(Long id, String name, String category, String price) {
        Product product = new Product();
        product.setId(id);
        product.setName(name);
        product.setCategory(category);
        product.setPrice(new BigDecimal(price));
        return product;
    }

    private static Order order(Long id, Long customerId, String status) {
        Order order = new Order();
        order.setId(id);
        order.setCustomerId(customerId);
        order.setStatus(status);
        order.setItems(List.of(new OrderItem(1L, 2, new BigDecimal("10.00"))));
        return order;
    }
}
