package com.example.command.dto;

import jakarta.validation.constraints.NotBlank;

public class StatusUpdateRequest {

    @NotBlank(message = "Status must not be blank")
    private String status;

    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
}