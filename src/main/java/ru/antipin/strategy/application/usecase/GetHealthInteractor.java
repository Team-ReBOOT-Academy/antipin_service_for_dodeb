package ru.antipin.strategy.application.usecase;

import ru.antipin.strategy.application.config.StrategySettings;
import ru.antipin.strategy.application.port.in.GetHealthUseCase;
import ru.antipin.strategy.domain.model.HealthReport;

import java.util.Collections;

/**
 * Сценарий использования (Use Case): формирование отчета о состоянии сервиса для эндпоинта /health.
 */
public class GetHealthInteractor implements GetHealthUseCase {

    private final StrategySettings settings;

    public GetHealthInteractor(StrategySettings settings) {
        this.settings = settings;
    }

    @Override
    public HealthReport getHealth() {
        return new HealthReport(
                "UP",
                settings.serviceName(),
                settings.version(),
                Collections.emptyMap()
        );
    }
}
