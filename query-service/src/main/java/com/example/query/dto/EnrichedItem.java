package com.example.query.dto;

import java.math.BigDecimal;

/**
 * Represents an order item enriched with product category data from the Kafka Streams join.
 */
public class EnrichedItem {
    private Long productId;
    private Integer quantity;
    private BigDecimal price;
    private String category;

    public EnrichedItem() {}

    public EnrichedItem(Long productId, Integer quantity, BigDecimal price, String category) {
        this.productId = productId;
        this.quantity = quantity;
        this.price = price;
        this.category = category;
    }

    public Long getProductId() { return productId; }
    public void setProductId(Long productId) { this.productId = productId; }
    public Integer getQuantity() { return quantity; }
    public void setQuantity(Integer quantity) { this.quantity = quantity; }
    public BigDecimal getPrice() { return price; }
    public void setPrice(BigDecimal price) { this.price = price; }
    public String getCategory() { return category; }
    public void setCategory(String category) { this.category = category; }

    public double totalValue() {
        return price.doubleValue() * quantity;
    }
}
