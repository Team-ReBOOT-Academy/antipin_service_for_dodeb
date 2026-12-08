package ru.antipin.strategy.domain.model;

import java.util.Map;

/**
 * Доменная модель отчета о состоянии сервиса (/health).
 */
public record HealthReport(
        String status,
        String service,
        String version,
        Map<String, ComponentHealth> components
) {
    public record ComponentHealth(String status, String details) {
    }
}
