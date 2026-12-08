package ru.antipin.strategy.infrastructure.adapter.in.web.dto;

import java.util.Map;

public record HealthResponse(
        String status,
        String service,
        String version,
        Map<String, ComponentStatus> components
) {
}
