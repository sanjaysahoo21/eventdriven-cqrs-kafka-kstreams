package com.example.command.event;

public record OrderUpdatedEvent(Long orderId, String newStatus) {}
