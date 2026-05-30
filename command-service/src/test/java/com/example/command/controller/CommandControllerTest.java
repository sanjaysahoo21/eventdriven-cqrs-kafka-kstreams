package com.example.command.controller;

import com.example.command.domain.Order;
import com.example.command.domain.OrderItem;
import com.example.command.domain.Product;
import com.example.command.service.CommandService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class CommandControllerTest {

    private final CommandService commandService = mock(CommandService.class);
    private final MockMvc mvc = MockMvcBuilders.standaloneSetup(new CommandController(commandService)).build();
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void createProductReturnsCreatedProduct() throws Exception {
        Product saved = new Product();
        saved.setId(1L);
        saved.setName("Keyboard");
        saved.setCategory("Accessories");
        saved.setPrice(new BigDecimal("49.99"));
        when(commandService.createProduct(any(Product.class))).thenReturn(saved);

        mvc.perform(post("/api/products")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of(
                                "name", "Keyboard",
                                "category", "Accessories",
                                "price", 49.99))))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.id").value(1))
                .andExpect(jsonPath("$.category").value("Accessories"));
    }

    @Test
    void createOrderReturnsCreatedOrder() throws Exception {
        Order saved = new Order();
        saved.setId(2L);
        saved.setCustomerId(99L);
        saved.setStatus("CREATED");
        saved.setItems(List.of(new OrderItem(1L, 3, new BigDecimal("12.50"))));
        when(commandService.createOrder(any(Order.class))).thenReturn(saved);

        mvc.perform(post("/api/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of(
                                "customerId", 99,
                                "items", List.of(Map.of("productId", 1, "quantity", 3, "price", 12.50))))))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.id").value(2))
                .andExpect(jsonPath("$.status").value("CREATED"));
    }

    @Test
    void updateOrderStatusReturnsUpdatedOrder() throws Exception {
        Order saved = new Order();
        saved.setId(3L);
        saved.setCustomerId(88L);
        saved.setStatus("PAID");
        saved.setItems(List.of(new OrderItem(1L, 1, new BigDecimal("25.00"))));
        when(commandService.updateOrderStatus(eq(3L), eq("PAID"))).thenReturn(saved);

        mvc.perform(put("/api/orders/3/status")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of("status", "PAID"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(3))
                .andExpect(jsonPath("$.status").value("PAID"));
    }
}
