package com.vikas.orderflow.paymentservice.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public record DltReplayRequest(
        @NotBlank String targetTopic,
        String messageKey,
        @NotNull Object payload
) {
}