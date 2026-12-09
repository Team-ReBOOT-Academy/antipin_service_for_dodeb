package ru.antipin.strategy.domain.strategy;

/**
 * Составной ключ изоляции состояния стратегии и индикаторов: прогон + инструмент + торговая дата.
 */
public record StrategyStateKey(
        String runId,
        String instrument,
        String tradingDate
) {
}
