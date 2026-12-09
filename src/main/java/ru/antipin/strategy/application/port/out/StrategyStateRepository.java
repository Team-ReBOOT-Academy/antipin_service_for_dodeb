package ru.antipin.strategy.application.port.out;

import ru.antipin.strategy.domain.strategy.RsiIndicatorState;
import ru.antipin.strategy.domain.strategy.RunInstrumentKey;
import ru.antipin.strategy.domain.strategy.StrategyStateKey;

/**
 * Выходной порт хранения и изоляции состояния скользящих окон и позиций стратегии.
 */
public interface StrategyStateRepository {

    RsiIndicatorState getOrCreateState(StrategyStateKey key, int maxWindowSize);

    /**
     * Проверяет непрерывность sequenceNumber для пары (runId, instrument).
     *
     * @return true, если обнаружен пропуск или нарушение порядка номеров свечей (DEGRADED).
     */
    boolean checkAndUpdateSequenceGap(RunInstrumentKey key, long sequenceNumber);
}
