package com.barclays.trade.dto.request;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
public record StatusUpdateRequest(@NotBlank String status, @Size(max = 4000) String notes) {}
