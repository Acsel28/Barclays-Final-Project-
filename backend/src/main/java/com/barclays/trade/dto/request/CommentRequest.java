package com.barclays.trade.dto.request;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
public record CommentRequest(@NotBlank @Size(max = 4000) String content, @NotBlank @Size(max = 100) String author) {}
