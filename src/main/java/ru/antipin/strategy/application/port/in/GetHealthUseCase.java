package ru.antipin.strategy.application.port.in;

import ru.antipin.strategy.domain.model.HealthReport;

/**
 * Входной порт (Use Case) получения состояния доступности сервиса.
 */
public interface GetHealthUseCase {
    HealthReport getHealth();
}
