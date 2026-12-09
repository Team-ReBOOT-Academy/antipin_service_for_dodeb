package ru.antipin.strategy.domain.strategy;

/**
 * Ключ отслеживания последовательности sequenceNumber в разрезе прогона и инструмента.
 */
public record RunInstrumentKey(
        String runId,
        String instrument
) {
}
