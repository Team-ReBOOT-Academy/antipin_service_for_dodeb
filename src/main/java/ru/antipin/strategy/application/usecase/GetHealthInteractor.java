package ru.antipin.strategy.application.usecase;

import ru.antipin.strategy.application.config.StrategySettings;
import ru.antipin.strategy.application.port.in.GetHealthUseCase;
import ru.antipin.strategy.application.port.out.DatabaseHealthPort;
import ru.antipin.strategy.domain.model.HealthReport;

import java.util.Map;

/**
 * Сценарий использования (Use Case): формирование отчета о состоянии сервиса и БД для эндпоинта /health.
 */
public class GetHealthInteractor implements GetHealthUseCase {

    private final StrategySettings settings;
    private final DatabaseHealthPort databaseHealthPort;

    public GetHealthInteractor(StrategySettings settings, DatabaseHealthPort databaseHealthPort) {
        this.settings = settings;
        this.databaseHealthPort = databaseHealthPort;
    }

    @Override
    public HealthReport getHealth() {
        boolean dbUp = databaseHealthPort.isDatabaseUp();
        HealthReport.ComponentHealth dbComponent = dbUp
                ? new HealthReport.ComponentHealth("UP", null)
                : new HealthReport.ComponentHealth("DOWN", "database connection unavailable");

        return new HealthReport(
                dbUp ? "UP" : "DEGRADED",
                settings.serviceName(),
                settings.version(),
                Map.of("database", dbComponent)
        );
    }
}
