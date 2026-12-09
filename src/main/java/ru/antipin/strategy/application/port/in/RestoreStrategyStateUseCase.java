package ru.antipin.strategy.application.port.in;

import ru.antipin.strategy.application.port.out.StrategyStateRepository;

/**
 * Входной порт (Use Case) восстановления состояния стратегии и счетчиков из БД при старте сервиса.
 */
public interface RestoreStrategyStateUseCase {
    StrategyStateRepository.RecoverySummary restoreOnStartup();
}
