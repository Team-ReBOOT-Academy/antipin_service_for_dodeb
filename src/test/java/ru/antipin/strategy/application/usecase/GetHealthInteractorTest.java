package ru.antipin.strategy.application.usecase;

import org.junit.jupiter.api.Test;
import ru.antipin.strategy.application.config.StrategySettings;
import ru.antipin.strategy.domain.model.HealthReport;

import static org.junit.jupiter.api.Assertions.*;

class GetHealthInteractorTest {

    private final StrategySettings settings = new StrategySettings(
            "secret", "antipin-aa", "Антипин Александр", "МПБ-401",
            "rsi-reversal", "RSI Reversal Strategy", "antipin_service_for_dodeb", "1.0.0"
    );

    @Test
    void shouldReportUpWhenDatabaseIsHealthy() {
        GetHealthInteractor interactor = new GetHealthInteractor(settings, () -> true);
        HealthReport report = interactor.getHealth();

        assertEquals("UP", report.status());
        assertEquals("UP", report.components().get("database").status());
        assertNull(report.components().get("database").details());
    }

    @Test
    void shouldReportDegradedWithoutLeakingSecretsWhenDatabaseIsDown() {
        GetHealthInteractor interactor = new GetHealthInteractor(settings, () -> false);
        HealthReport report = interactor.getHealth();

        assertEquals("DEGRADED", report.status());
        assertEquals("DOWN", report.components().get("database").status());
        assertEquals("database connection unavailable", report.components().get("database").details());
    }
}
