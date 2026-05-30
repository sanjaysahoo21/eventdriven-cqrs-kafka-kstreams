package com.example.command.controller;

import com.example.command.domain.Order;
import com.example.command.domain.Product;
import com.example.command.dto.StatusUpdateRequest;
import com.example.command.service.CommandService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api")
public class CommandController {

    private final CommandService commandService;

    public CommandController(CommandService commandService) {
        this.commandService = commandService;
    }

    @PostMapping("/products")
    public ResponseEntity<Product> createProduct(@Valid @RequestBody Product product) {
        return new ResponseEntity<>(commandService.createProduct(product), HttpStatus.CREATED);
    }

    @PostMapping("/orders")
    public ResponseEntity<Order> createOrder(@Valid @RequestBody Order order) {
        return new ResponseEntity<>(commandService.createOrder(order), HttpStatus.CREATED);
    }

    @PutMapping("/orders/{orderId}/status")
    public ResponseEntity<Order> updateOrderStatus(@PathVariable Long orderId, @Valid @RequestBody StatusUpdateRequest request) {
        return ResponseEntity.ok(commandService.updateOrderStatus(orderId, request.getStatus()));
    }
}
