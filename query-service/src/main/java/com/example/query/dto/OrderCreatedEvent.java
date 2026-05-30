package com.example.query.dto;

import java.util.List;

public class OrderCreatedEvent {
    private Long id;
    private Long customerId;
    private String status;
    private List<OrderItem> items;

    public OrderCreatedEvent() {}
    public OrderCreatedEvent(Long id, Long customerId, String status, List<OrderItem> items) {
        this.id = id; this.customerId = customerId; this.status = status; this.items = items;
    }
    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public Long getCustomerId() { return customerId; }
    public void setCustomerId(Long customerId) { this.customerId = customerId; }
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    public List<OrderItem> getItems() { return items; }
    public void setItems(List<OrderItem> items) { this.items = items; }
}
