package com.example.command.event;
import java.math.BigDecimal;

public record ProductCreatedEvent(Long id, String name, String category, BigDecimal price) {}
