package com.example.command.event;
import com.example.command.domain.OrderItem;
import java.util.List;

public record OrderCreatedEvent(Long id, Long customerId, String status, List<OrderItem> items) {}
