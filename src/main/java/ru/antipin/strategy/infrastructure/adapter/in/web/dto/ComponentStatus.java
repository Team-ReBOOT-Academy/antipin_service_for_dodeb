package ru.antipin.strategy.infrastructure.adapter.in.web.dto;

import com.fasterxml.jackson.annotation.JsonInclude;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ComponentStatus(
        String status,
        String details
) {
}
