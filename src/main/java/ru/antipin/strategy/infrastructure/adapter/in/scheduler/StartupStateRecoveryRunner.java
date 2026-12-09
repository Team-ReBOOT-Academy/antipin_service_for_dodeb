package ru.antipin.strategy.infrastructure.adapter.in.scheduler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.stereotype.Component;
import ru.antipin.strategy.application.port.in.RestoreStrategyStateUseCase;

/**
 * Входной адаптер жизненного цикла: восстанавливает состояние стратегии и счетчиков из PostgreSQL
 * сразу после применения миграций Flyway и ДО запуска слушателей Kafka.
 */
@Component
public class StartupStateRecoveryRunner implements SmartInitializingSingleton {

    private static final Logger log = LoggerFactory.getLogger(StartupStateRecoveryRunner.class);

    private final RestoreStrategyStateUseCase restoreStrategyStateUseCase;

    public StartupStateRecoveryRunner(RestoreStrategyStateUseCase restoreStrategyStateUseCase) {
        this.restoreStrategyStateUseCase = restoreStrategyStateUseCase;
    }

    @Override
    public void afterSingletonsInstantiated() {
        try {
            restoreStrategyStateUseCase.restoreOnStartup();
        } catch (Exception e) {
            log.error("Ошибка восстановления состояния из БД при старте: {}", e.getMessage());
            throw e;
        }
    }
}
